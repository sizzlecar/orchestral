"""Offline macOS regrading of public synthetic edits. No credentials or live provider."""

import argparse
import json
from pathlib import Path

import contract_package as probe
from contract_batch import ROOT, digest, driver, read, review, save, sha

REPORTS = ROOT.parent / "reports"
REPORT = REPORTS / "2026-12-26-contract-package.json"
EDITS = REPORTS / "2026-12-26-contract-package-edits.json"


def export(raw):
    assert sha(raw / "report.json") == sha(REPORT)
    return {
        case: {
            arm: {
                "snapshot": read(raw / "live" / case / arm / "final.json"),
                "files": {
                    name: (raw / "live" / case / arm / name).read_text()
                    for name in driver.FILES
                },
            }
            for arm in order
        }
        for case, order in probe.ORDER.items()
    }


def check(case, record, submission):
    snapshot = submission["snapshot"]
    files = submission["files"]
    assert set(files) == set(driver.FILES)
    canonical = json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n"
    assert digest(canonical) == record["submission"]
    final = {**probe.fixture(case), **files}
    assert {n: digest(data) for n, data in final.items()} == {
        n: v["sha256"] for n, v in snapshot.items()
    }
    grade = review.grade(case, files)
    assert all(record[k] == v for k, v in grade.items())
    grid = probe.grid(case, files)
    assert record["grid"] == grid
    behavior = (
        all(
            grade[k]
            for k in ("public", "helper", "suite", "detect_logic", "detect_wiring")
        )
        and grid["public"] == grid["helper"] == grid["total"]
    )
    # Runtime history and delivery need private events. They are not inferred from the patch.
    assert record["verified"] == bool(
        behavior
        and record["scope"]
        and record["delivered"]
        and record["verified_round"]
    )
    return behavior


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--export", type=Path, metavar="PRIVATE_RUN")
    args = parser.parse_args()
    report = read(REPORT)
    plan = report["plan"]
    assert all(sha(ROOT / name) == value for name, value in plan["sources"].items())
    assert plan["order"] == probe.ORDER and probe.setup() == plan["fixtures"]
    probe.controls()
    edits = export(args.export) if args.export else read(EDITS)
    assert set(edits) == set(report["groups"]) == set(probe.ORDER)
    for case, order in probe.ORDER.items():
        rows = report["groups"][case]["rows"]
        assert list(edits[case]) == list(rows) == order
        for arm in order:
            print(
                case,
                arm,
                "behavior and tests",
                check(case, rows[arm], edits[case][arm]),
            )
    if args.export:
        save(EDITS, edits)


if __name__ == "__main__":
    main()
