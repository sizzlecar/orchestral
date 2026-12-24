"""Differentiate direct named checks in the returned view from recoverable stored output."""

import argparse
import os
from collections import Counter, defaultdict
from pathlib import Path

from a_command_retention import restrict
from a_replacement import attempt_dir
from action_trace import direct_test, executions, load
from exercises import save, sha
from foreground_panel import ROOT, catalog_for
from native_evidence import final_text
from response_rounds import read
from score import calls_in_order
from unobserved_exit import digest, replacement_attempts
from verification_rounds import audit


def evidence(actions, raw, records, checks):
    targets = {t for check in checks for t in check["fail_to_pass"]}
    guards = {t for check in checks for t in check["pass_to_pass"]}
    packages = {check["package"] for check in checks}
    if not targets or not guards:
        raise ValueError("incomplete verification inventory")
    visible = restrict(actions, raw)
    flags = {}
    for key, tests in [("target", targets), ("guard", guards)]:
        for scope, batch in [("retained", actions), ("inline", visible)]:
            outcome = audit(batch, records, tests, packages)
            at = outcome["target_at"]
            flags[f"{key}_{scope}"] = at is not None
            if scope == "inline":
                flags[f"{key}_before_followup"] = (
                    at is not None and at < outcome["requests"]
                )
        if flags[key + "_inline"] and not flags[key + "_retained"]:
            raise ValueError("inconsistent inline coverage")
    commands = executions(actions)
    tests = [c for c in commands if direct_test(c.command)]
    flags.update(
        commands=len(commands),
        unknown_exit=sum(c.exit_code is None for c in commands),
        nonzero_test=sum(c.exit_code not in (0, None) for c in tests),
        dropped_test=sum(not c.complete_output for c in tests),
        failed_summary=sum(
            "test result: FAILED" in c.stdout or "test result: FAILED" in c.stderr
            for c in commands
        ),
        archived_chunks=sum(
            a.tool in ("exec_command", "write_stdin")
            and a.result.get("kind") == "artifact"
            for a in raw
        ),
    )
    return flags


def cases(prior, recovery, transfer, receipt):
    data = read(receipt)
    index = {}
    for row in data["observations"]:
        key = row["part"], row["task"], row["repetition"], row["arm"]
        if key in index:
            raise ValueError("duplicate observation")
        index[key] = row
    for part, root, kind in (
        ("prior", prior, "coding"),
        ("transfer", transfer, "transfer"),
    ):
        if not root:
            continue
        plan = read(root / "plan.json")
        registration = ROOT / f"reports/2026-12-24-foreground-{kind}-registered.json"
        if plan != read(registration):
            raise ValueError("unregistered study")
        replacements = {}
        if part == "prior":
            expected = read(ROOT / "reports/2026-12-24-foreground-recovered.json")
            if (
                data["panels"]["prior"] != expected["panels"]["prior"]
                or [row for row in data["observations"] if row["part"] == part]
                != expected["observations"]
            ):
                raise ValueError("changed recovered study")
            replacements = replacement_attempts(
                plan, recovery, data["panels"]["prior"]["replacement"]["rows"]
            )
        catalog = catalog_for(ROOT, plan["catalog"])
        tasks = {t["id"]: t for t in read(catalog)["tasks"]}
        for entry in plan["order"]:
            key = (part, *entry)
            row = index.pop(key)
            f, rep = replacements.get(
                tuple(entry), (attempt_dir(root, plan, entry), entry[1])
            )
            result = read(f / "result.json")
            if (
                result["task"] != entry[0]
                or result["repetition"] != rep
                or sha(f / "result.json") != row["result"]
            ):
                raise ValueError("wrong attempt")
            yield key, f, row, tasks[entry[0]]["checks"], len(result["turns"])
    if index:
        raise ValueError("extra observations")


def review(prior, recovery, transfer, receipt):
    totals = defaultdict(lambda: defaultdict(Counter))
    rows = []
    for key, folder, row, checks, turn in cases(prior, recovery, transfer, receipt):
        peer = "orch" if key[-1] == "baseline" else key[-1]
        meter = folder / f"meter/turn-{turn}.jsonl"
        log = folder / f"turn-{turn}/stdout.txt"
        outcome = evidence(
            load(folder, peer, turn),
            load(folder, peer, turn, expand_artifacts=False),
            calls_in_order(meter),
            checks,
        )
        if (
            outcome["target_retained"] != row["metrics"]["target_after_edit"]
            or outcome["unknown_exit"] != row["metrics"]["unknown_exit"]
        ):
            raise ValueError("different evidence")
        totals[key[0]][key[-1]].update(outcome)
        rows.append(
            {
                "order": list(key),
                "result": row["result"],
                "turn": turn,
                "meter": sha(meter),
                "answer": digest(final_text(peer, log.read_text())),
                "flags": outcome,
            }
        )
    return {
        "scope": "Last turn only. Complete direct cargo test after the last dedicated edit, using retained outputs or excluding stored command chunks. No credit inferred for artifact reads, shell edits, actual prompt inclusion or answer correctness.",
        "receipt": sha(receipt),
        "driver": sha(Path(__file__)),
        "totals": totals,
        "rows": rows,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("prior", "recovery", "receipt", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--transfer", type=Path)
    opts = parser.parse_args()
    save(opts.output, review(opts.prior, opts.recovery, opts.transfer, opts.receipt))
