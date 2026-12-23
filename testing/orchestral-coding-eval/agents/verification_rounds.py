"""Locate direct target checks before delivery or budget exhaustion on public A."""

import argparse
from collections import Counter
from dataclasses import replace
from pathlib import Path

from action_trace import EDITS, direct_test, executions, load, passing_tests
from command_costs import stage
from exercises import HERE, save, sha
from response_rounds import matched, read
from score import calls_in_order, collect


def after_target(rounds, tests, verified):
    """Charge the next request once, even when two checks finish together."""
    if verified is None:
        return None
    batch = rounds[verified - 1][2]
    exiting = [test for test in tests if test.end == verified]
    result = {
        "tool_results": len(batch),
        "test_commands": len(exiting),
        "named_passes": sorted(len(passing_tests(t.stdout)) for t in exiting),
        "next_uncached": None,
    }
    if verified < len(rounds):
        usage = rounds[verified][1].get("usage")
        if usage is not None:
            total = usage["input_tokens"]
            cached = usage["input_tokens_details"]["cached_tokens"]
            if not 0 <= cached <= total:
                raise ValueError("invalid cache usage")
            result["next_uncached"] = total - cached
    return result


def audit(actions, records, targets, packages):
    # Provider turns delimit causal batches even when local tools ran sequentially.
    rounds = list(matched(records, actions))
    end = None
    ordered = []
    for step, (_, _, batch) in enumerate(rounds, 1):
        if not batch:
            continue
        if end is not None and min(a.start for a in batch) < end:
            raise ValueError("overlapping model turns")
        if any(a.end < a.start for a in batch):
            raise ValueError("reversed action")
        end = max(a.end for a in batch)
        ordered.extend(replace(a, start=step, end=step) for a in batch)
    edits = [a for a in ordered if a.tool in EDITS]
    last = max((a.end for a in edits), default=None)
    tests = [cmd for cmd in executions(ordered) if direct_test(cmd.command)]
    observed = set()
    verified = None
    for test in sorted(
        tests, key=lambda c: c.end if c.end is not None else len(rounds) + 1
    ):
        if (
            last is not None
            and test.start > last
            and test.end is not None
            and test.exit_code == 0
            and test.complete_output
            and not test.tool_error
            and not test.interactive
        ):
            observed.update(passing_tests(test.stdout))
            if targets and targets <= observed:
                verified = test.end
                break
    first = min((test.start for test in tests), default=None)
    first_tests = [t for t in tests if t.start == first]
    whole = {f"cargo test -p {pkg}" for pkg in packages}
    return {
        "requests": len(rounds),
        "poll_only": sum(label == "poll_only" for label, _, _ in rounds),
        "denied": sum(row.get("rejected") == "request cap" for row in records),
        "last_edit": last,
        "first_test": first,
        "whole_package_first": any(c.command in whole for c in first_tests),
        "whole_package_nonzero_first": any(
            c.command in whole and c.exit_code not in (0, None) for c in first_tests
        ),
        "target_at": verified,
        "verification_batch": after_target(rounds, tests, verified),
        "subsequent_tool_batches": sum(
            bool(actions) for _, _, actions in rounds[verified:]
        )
        if verified is not None
        else None,
        "last_batch": rounds[-1][0] if rounds else None,
    }


def summarize(root, registration, incident, count):
    evidence = stage(root, registration, incident, count)
    plan = read(registration)
    cases = {t["id"]: t for t in read(HERE.parent / "tasks.json")["tasks"]}
    scores = collect(root / "jobs")["attempts"]
    selected = evidence["checkpoint"]["tasks"]
    rows = []
    totals = {}
    for i, arm in enumerate(plan["clients"]):
        counts = Counter()
        used = set()
        seen = set()
        for item in scores[arm]:
            name, rep = item["task"], item["repetition"]
            if name not in selected:
                continue
            if (name, rep) in seen:
                raise ValueError("repeated observation")
            seen.add((name, rep))
            folder = root / "jobs" / f"client-{i}" / name / f"attempt-{rep}"
            turn = 1 + int(cases[name].get("inspect_first", False))
            if len(read(folder / "result.json")["turns"]) != turn:
                raise ValueError("missing final turn")
            checks = cases[name]["checks"]
            targets = {t for check in checks for t in check["fail_to_pass"]}
            packages = {check["package"] for check in checks}
            journal = folder / "meter" / f"turn-{turn}.jsonl"
            records = calls_in_order(journal)
            for row in records:
                if "reserved_usd" not in row:
                    continue
                key = row["provider_request_id"]
                if not key or key in used:
                    raise ValueError("unlinked provider request")
                used.add(key)
            audit_row = audit(load(folder, arm, turn), records, targets, packages)
            rows.append(
                {
                    "task": name,
                    "client": arm,
                    "rep": rep,
                    "result": sha(folder / "result.json"),
                    "meter": sha(journal),
                    "patch": item["patch"],
                    "delivered": item["delivered"],
                    "eligible": item["automated"],
                    **audit_row,
                }
            )
            verified = audit_row["target_at"] is not None
            counts.update(
                attempts=1,
                eligible=int(item["automated"]),
                target_observed=int(verified),
                target_and_eligible=int(verified and item["automated"]),
                later_tool_use=int(bool(audit_row["subsequent_tool_batches"])),
                verified_cap_losses=int(
                    verified
                    and item["patch"]
                    and not item["delivered"]
                    and audit_row["denied"] > 0
                ),
                cap_losses=int(not item["delivered"] and audit_row["denied"] > 0),
                whole_package_first=int(audit_row["whole_package_first"]),
                whole_package_nonzero_first=int(
                    audit_row["whole_package_nonzero_first"]
                ),
            )
        if (
            seen != {(t, r) for t in selected for r in range(1, 6)}
            or counts["eligible"]
            != evidence["checkpoint"]["arms"][arm]["normal_and_verified"]
        ):
            raise ValueError("incomplete evidence")
        totals[arm] = counts
    return {
        "scope": "Public A prefix only. Last turn, direct complete successful Cargo commands after dedicated edit batches with every F2P test named. Other verification, shell edits and claims need review. Subsequent tool use can be necessary. No score adjustment.",
        "sources": {
            name: sha(HERE / name)
            for name in (
                "verification_rounds.py",
                "response_rounds.py",
                "command_costs.py",
                "action_trace.py",
                "score.py",
            )
        },
        "checkpoint": evidence["checkpoint"],
        "counts": totals,
        "rows": rows,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "incident", "output"):
        cli.add_argument(name, type=Path)
    cli.add_argument("count", type=int)
    options = vars(cli.parse_args())
    dest = options.pop("output")
    if dest.exists():
        cli.error("new output required")
    save(dest, summarize(**options))
