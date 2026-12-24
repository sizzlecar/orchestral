"""Check usage and recorded decisions in the preregistered regression expectation study."""

import argparse
from collections import Counter
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from expectation_choice import gates
from meter import quote
from native_evidence import ledger_check
from score import read_lines


def check_study(root, registration, grade, verify):
    plan = read(registration)
    study = read(root / "report.json")
    trials = study.pop("trials")
    paid = study.pop("estimated_usd")
    if study != plan or any(sha(HERE / k) != v for k, v in plan["sources"].items()):
        raise ValueError("different registration")
    result = grade(trials)
    if result != read(root / "gates.json"):
        raise ValueError("gate discrepancy")
    records = []
    for t in trials:
        folder = root / "{case}-{repetition}-{arm}".format(**t)
        (r,) = read_lines(folder / "meter.jsonl")
        usage = r["usage"]
        if (
            r["model"] != plan["model"]
            or r["http_status"] != 200
            or not r["current_prompt"]
            or t["input"] != usage["input_tokens"]
            or t["output"] != usage["output_tokens"]
            or t["cached"] != usage["input_tokens_details"]["cached_tokens"]
            or t["usd"] != quote(r["model"], usage)
            or t["usd"] != r["estimated_usd"]
            or read_lines(folder / "meter.starts") != [{"index": 1, "id": r["id"]}]
        ):
            raise ValueError("usage discrepancy")
        verify(folder, t, r)
        records.append(r)
    if (
        any(
            len({r[key] for r in records if r[key]}) != len(plan["order"])
            for key in ("response_id", "provider_request_id", "id")
        )
        or ledger_check(read_lines(root / "ledger.jsonl"), records, plan["usd_cap"])
        != paid
    ):
        raise ValueError("missing settlement")
    return result


def audit(root, *, registration=None, grade=gates, verify=None):
    counts = {}

    def validate(folder, t, r):
        if verify is not None:
            verify(folder, t, r)
        observed = t["observed"]
        if r["calls"] != ["file_write"] or r["status"] != "completed":
            choice = "no_single_write"
        elif observed is None:
            choice = "invalid"
        elif set(observed) == {"defect", "ordinary", "adjacent"} and all(
            type(v) is bool for v in observed.values()
        ):
            choice = "correct" if all(observed.values()) else "mismatch"
        else:
            raise ValueError("invalid field flags")
        if choice != t["choice"] or (
            choice == "no_single_write" and observed is not None
        ):
            raise ValueError("choice mismatch")
        counts.setdefault(t["arm"], Counter()).update([choice])
        counts[t["arm"]].update(
            "wrong_" + k for k, v in (observed or {}).items() if not v
        )
        counts[t["arm"]].update(
            input=t["input"], output=t["output"], cached=t["cached"], usd=t["usd"]
        )

    result = check_study(
        root,
        registration or HERE.parent / "reports/2026-12-24-expectation-choice-plan.json",
        grade,
        validate,
    )
    return {
        "scope": "Recorded field flags and request accounting. Raw model arguments were not retained. No proposals were executed.",
        "source": sha(root / "report.json"),
        "driver": sha(Path(__file__)),
        "counts": counts,
        "gates": result,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("root", type=Path)
    ap.add_argument("output", type=Path)
    args = ap.parse_args()
    if args.output.exists():
        ap.error("use a new output")
    save(args.output, audit(args.root))
