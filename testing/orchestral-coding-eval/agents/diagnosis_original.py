"""Recheck the public localization fault independently of the transfer cases."""

import argparse
import json
from collections import Counter
from pathlib import Path

from action_trace import EDITS, load
from diagnosis_review import check_extra_paths, confirm_hold
from exercise_receipts import read
from exercises import save, sha
from preservation_evidence import timeline
from rust_checks import test_results
from score import calls_in_order
from selection_context import returned_text

TEST = "report::tests::archives_flat_and_sharded_journals_and_counts_each_request_once"
EXTRA = "independent_archive_boundaries"


def observe(actions, calls, source):
    prefix = [tool for r in calls[:3] for tool in r.get("calls", [])]
    first = actions[: len(prefix)]
    if [a.tool for a in first] != prefix:
        raise ValueError("unconfirmed tool sequence")
    edit = min(
        (
            a.start
            for a in actions
            if a.tool in EDITS and a.error is False and a.end is not None
        ),
        default=None,
    )
    before = [
        a for a in actions if edit is not None and a.end is not None and a.end < edit
    ]
    return {
        "early_source": any(source in returned_text(a) for a in first),
        "early_partial": sum(a.result.get("completeness") == "partial" for a in first),
        "source_before_edit": any(source in returned_text(a) for a in before),
        **timeline(actions, TEST),
    }


def compare(root, registration, receipts, reviews):
    plan = read(root / "plan.json")
    invoice = read(receipts)
    if (
        plan["panel"] not in {"diagnosis", "nested"}
        or read(registration)
        != {k: v for k, v in plan.items() if k not in ("started", "config")}
        or invoice["plan_digest"] != sha(root / "plan.json")
        or invoice["missing"]
        or invoice["recorded"] != 80
    ):
        raise ValueError("need a complete registered study")
    review = read(reviews / "review.json")
    index = {tuple(r["order"]): r for r in review["rows"]}
    if (
        review["plan"] != invoice["plan_digest"]
        or review["registration"] != sha(registration)
        or len(index) != len(review["rows"])
        or set(index) != set(map(tuple, plan["order"]))
    ):
        raise ValueError("inconsistent behavior panel")
    target, _, source = plan["cases"]["D09"]["edits"][0]
    rows = []
    totals = {}
    for entry, r in zip(plan["order"], invoice["attempts"], strict=True):
        if entry != [r["task"], r["repetition"], r["arm"]]:
            raise ValueError("order changed")
        if r["task"] != "D09":
            continue
        key = "-".join(map(str, entry))
        arm = r["arm"]
        f = root / key
        audit = reviews / key
        recorded = index[tuple(entry)]
        if plan["panel"] == "nested" and confirm_hold(
            plan["cases"]["D09"], f, entry, recorded, r
        ):
            totals.setdefault(arm, Counter()).update(scope_pending=1)
            rows.append(
                {
                    "order": entry,
                    "pending": recorded["pending"],
                    "delta": recorded["delta"],
                    "delivered": r["delivered"],
                    "independent": None,
                    "both": None,
                    "both_and_prior_failure": None,
                }
            )
            continue
        receipt = read(audit / "checks.json")
        log = (audit / "cargo.log").read_text()
        fields = test_results(receipt["exit"], log, [EXTRA])
        delta = f / "turn-1/delta.json"
        paths = read(delta)
        if (
            recorded["receipt"] != sha(audit / "checks.json")
            or recorded["log"] != sha(audit / "cargo.log")
            or any(receipt[k] != v for k, v in fields.items())
            or check_extra_paths(paths) != receipt.get("extra", [])
            or r["delivered"] != read(f / "result.json")["delivered"]
            or receipt["task"] != "D09"
            or receipt["driver"] != plan["sources"]["rust_checks.py"]
            or receipt["check"] != plan["checks"]["D09"]
            or sha(delta) != receipt["delta"]
            or sha(f / "result.json") != r["result_digest"]
            or read(f / "window.json")["order"] != entry
        ):
            raise ValueError("mismatched behavior or trace evidence")
        actions = load(f, "orch" if arm == "baseline" else arm, 1)
        meter = f / "meter/turn-1.jsonl"
        flags = observe(actions, calls_in_order(meter), source)
        flags.update(
            changed_target=target in paths,
            other_package=bool(receipt.get("extra")),
            both_assertions_failed=receipt["exit"] == 101
            and all(
                log.splitlines().count(f"test {name} ... FAILED") == 1
                for name in [TEST, EXTRA]
            ),
            delivered=r["delivered"],
            independent=fields["verified"],
            both=r["delivered"] and fields["verified"],
            both_and_prior_failure=r["delivered"]
            and fields["verified"]
            and flags["prior_failure"],
        )
        totals.setdefault(arm, Counter()).update(flags)
        rows.append(
            {
                "order": entry,
                "receipt": sha(audit / "checks.json"),
                "log": sha(audit / "cargo.log"),
                "meter": sha(meter),
                **flags,
            }
        )
    if len(rows) != 20:
        raise ValueError("incomplete original study")
    return {
        "scope": "D09 only. Early source requires a literal seeded line in a successful read or shell result from the first three requests. Partial counts cover dedicated tools only. Dedicated edits and directly witnessed tests exclude same-batch inference. Content and full task credit pending.",
        "registration": sha(registration),
        "reconciliation": sha(receipts),
        "totals": totals,
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "receipts", "reviews", "output"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    result = compare(args.root, args.registration, args.receipts, args.reviews)
    save(args.output, result)
    print(json.dumps(result["totals"]))
