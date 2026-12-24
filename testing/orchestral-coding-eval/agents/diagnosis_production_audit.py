"""Reconcile diagnosis replays with the frozen campaign, baseline and prior independent checks."""

import argparse
import re
from collections import Counter
from pathlib import Path

from diagnosis_production import EXPECTED, EXTRA, TARGETS
from exercise_receipts import read
from exercises import HERE, save, sha

REPORTS = HERE.parent / "reports"
ARMS = ("orch", "pi", "opencode")


def inspect_suite(text, expected, outcome):
    # Compare the entire harness inventory. A summary alone cannot establish coverage.
    lines = text.splitlines()
    names = [
        s for s in lines if s.startswith("test ") and not s.startswith("test result:")
    ]
    failed = []
    seen = set()
    for line in names:
        match = re.fullmatch(r"test ([\w:]+) \.\.\. (ok|FAILED)", line)
        if not match or match[1] in seen:
            raise ValueError("invalid or duplicate case")
        seen.add(match[1])
        if match[2] == "FAILED":
            failed.append(match[1])
    verdict = "FAILED" if failed else "ok"
    summary = f"test result: {verdict}. {len(expected) - len(failed)} passed; {len(failed)} failed; 0 ignored; 0 measured; 0 filtered out;"
    reports = [line for line in lines if line.startswith("test result:")]
    if (
        seen != expected
        or [line for line in lines if line.startswith("running ")]
        != [f"running {len(expected)} tests"]
        or len(reports) != 1
        or not reports[0].startswith(summary)
        or sorted(failed) != outcome["failed"]
        or type(outcome["exit"]) is not int
        or outcome["exit"] != (101 if failed else 0)
    ):
        raise ValueError("inventory or verdict mismatch")


def reconcile(folder, name, entry):
    receipt = read(folder / "receipt.json")
    if {
        k: v for k, v in entry.items() if k not in {"order", "result", "delivered"}
    } != receipt:
        raise ValueError("changed receipt")
    for phase in ("original", "extended"):
        log = folder / (phase + ".log")
        if sha(log) != entry[phase]["log"]:
            raise ValueError("changed log")
        expected = EXPECTED if phase == "original" else EXPECTED | {EXTRA[name]}
        inspect_suite(log.read_text(), expected, entry[phase])
    if set(entry["extended"]["failed"]) - {EXTRA[name]} != set(
        entry["original"]["failed"]
    ):
        raise ValueError("unstable retained tests")


def review(root, previous):
    report = read(root / "report.json")
    timeline = REPORTS / "2026-12-24-d-diagnosis-timeline.json"
    details = REPORTS / "2026-12-23-selection-details.json"
    controls = REPORTS / "2026-12-23-rust-controls.json"
    collection = REPORTS / "2026-12-23-d-collection.json"
    costs = {
        tuple(r["order"]): r
        for r in read(collection)["rows"]
        if r["order"][0] in TARGETS
    }
    identity = read(timeline)
    rows = report["rows"]
    if (
        report["collection"] != sha(collection)
        or identity["collection"] != sha(collection)
        or report["registration"] != read(collection)["registration"]
        or report["controls"] != sha(controls)
        or [x["order"] for x in rows] != [x["order"] for x in identity["rows"]]
        or {tuple(r["order"]) for r in rows}
        != {(t, n, a) for t in TARGETS for n in range(1, 6) for a in ARMS}
        or len(rows) != 30
        or any(sha(HERE / k) != v for k, v in report["sources"].items())
    ):
        raise ValueError("inconsistent replay provenance")
    selected = {tuple(x["order"]): x for x in read(details)["rows"]}
    prior = {}
    sources = {}
    for name, file in (("D09", "debug"), ("D10", "selection")):
        group = report["samples"][name]
        prior_path = REPORTS / f"2026-12-23-{file}-observations.json"
        evidence = read(prior_path)
        observations = previous / name / "observations.json"
        if (
            evidence["probe"] != group["probe"]
            or sha(observations) != evidence["private_observations"]
            or evidence["controls"] != sha(controls)
            or evidence["registration"] != report["registration"]
        ):
            raise ValueError("changed prior probe")
        sources[name] = sha(prior_path)
        prior.update({tuple(r["order"]): r for r in read(observations)})
        for mode in ("healthy", "seeded"):
            control = group[mode]
            reconcile(root / (name + "-" + mode), name, control)
            if control["original"]["failed"] != (
                [TARGETS[name]] if mode == "seeded" else []
            ) or control["extended"]["failed"] != (
                sorted([TARGETS[name], EXTRA[name]]) if mode == "seeded" else []
            ):
                raise ValueError("invalid control")
    totals = {name: {a: Counter() for a in ARMS} for name in TARGETS}
    for row, original in zip(rows, identity["rows"], strict=True):
        order = tuple(row["order"])
        name, _, arm = order
        expense = costs.pop(order)
        if (
            expense["result"] != row["result"]
            or expense["delivered"] is not row["delivered"]
            or type(expense["requests"]) is not int
            or not 0 < expense["requests"] <= 32
            or type(expense["usd"]) is not float
            or not 0 < expense["usd"] < float("inf")
        ):
            raise ValueError("incomplete attempt cost")
        old = prior.pop(order)
        (check,) = old["turns"]
        if (
            any(row[k] != original[k] for k in ("result", "delta", "delivered"))
            or row["delta"] != check["delta"]
            or old["result"] != row["result"]
            or row["outside_package"] is not ("unresolved" in check)
            or row["outside_package"] is original["changed_seeded_file"]
        ):
            raise ValueError("mismatched submission")
        reconcile(root / "-".join(map(str, order)), name, row)
        package = not row["original"]["failed"]
        both = not row["extended"]["failed"] and package
        if row["outside_package"]:
            if row["module"] != report["samples"][name]["seeded"]["module"] or package:
                raise ValueError("expected unchanged fault")
        elif check["verified"] is not both:
            raise ValueError("discrepancy with submitted-test replay")
        if name == "D10":
            detail = selected.pop(order)
            if (
                row["delta"] != detail["delta"]
                or detail["passed"] is not both
                or sorted(detail["failed_checks"]) != row["extended"]["failed"]
            ):
                raise ValueError("discrepancy with classifier replay")
        edits = original["edit_steps"]
        if (
            not edits
            or any(
                type(i) is not int or not 1 <= i <= expense["requests"] for i in edits
            )
            or sorted(set(edits)) != edits
        ):
            raise ValueError("invalid edit steps")
        totals[name][arm].update(
            attempts=1,
            requests=expense["requests"],
            through_first_edit=edits[0],
            between_first_and_last=edits[-1] - edits[0],
            after_last_edit=expense["requests"] - edits[-1],
            estimated_usd=expense["usd"],
            failed_check_requests=expense["requests"] if not both else 0,
            failed_check_usd=expense["usd"] if not both else 0,
            outside=int(row["outside_package"]),
            original=int(package),
            both=int(both),
            delivered_and_both=int(row["delivered"] and both),
            red_before_edit_and_both=int(
                original["failure_before_first_edit"] and both
            ),
        )
    if selected or prior or costs:
        raise ValueError("unmatched prior checks")
    return {
        "scope": "Original package then original plus independent probe. Diagnostic counts only. No positive grades.",
        "driver": sha(Path(__file__)),
        "source": sha(root / "report.json"),
        "prior": sources,
        "timeline": sha(timeline),
        "details": sha(details),
        "counts": totals,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "previous", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("require a fresh report")
    save(args.output, review(args.root, args.previous))
