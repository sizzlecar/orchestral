"""Separate repaired behavior from fault detection on the three localization transfers."""

import argparse
import os
import tempfile
from collections import Counter, defaultdict
from dataclasses import replace
from pathlib import Path

import diagnosis_sensitivity as sensitivity
from action_trace import load
from diagnosis_checks import CHECKS, verify
from diagnosis_original import observe
from diagnosis_review import confirm_hold
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from reproduction_trace import observe_reproduction
from response_rounds import matched
from score import calls_in_order


def detection(directory, pair, names):
    """Recompute the verdict from both full Rust transcripts, including failures."""
    passing = {}
    for condition in ("reference", "fault"):
        row = pair[condition]
        log = directory / f"{condition}.log"
        if row["names"] != names or not names or row["log"] != sha(log):
            raise ValueError("changed selection or transcript")
        failed = sensitivity.outcomes(row["exit"], log.read_text(), names)
        if row["failed"] != failed:
            raise ValueError("changed test verdict")
        passing[condition] = not failed
    detected = passing["reference"] and not passing["fault"]
    if pair["detected"] is not detected:
        raise ValueError("incorrect sensitivity claim")
    return detected


def validate_pair(task, template, attempt, directory, registration, receipt):
    pair = read(directory / "checks.json")
    turn = attempt / "turn-1"
    if (
        pair["registration"] != sha(registration)
        or pair["driver"] != sha(Path(sensitivity.__file__))
        or pair["result"] != receipt["result_digest"]
        or pair["delta"] != sha(turn / "delta.json")
        or pair["isolated_round_trip"] != (task["id"] == "DS1")
    ):
        raise ValueError("sensitivity receipt mismatch")
    # Reconstruct the exact source and test names. Never copy the client fix
    # into either implementation or accept a test list from the receipt alone.
    for condition in ("reference", "fault"):
        with sensitivity.clean_root(template) as root:
            try:
                _, names, module = sensitivity.isolate(
                    task, template, root, turn, condition == "reference"
                )
            except sensitivity.NeedsReview as exc:
                if (
                    pair["detected"] is not None
                    or pair.get("pending") != str(exc)
                    or "reference" in pair
                    or "fault" in pair
                ):
                    raise ValueError("unconfirmed review status") from exc
                return None
        if "pending" in pair or pair["detected"] is None:
            raise ValueError("unconfirmed review status")
        if module != pair[condition]["module"] or names != pair["reference"]["names"]:
            raise ValueError("test module or selection mismatch")
    return detection(directory, pair, names)


def reproduction_evidence(plan, task, attempt, arm, pair, detected):
    if plan["panel"] != "reproduction":
        return {}
    # The frozen value describes the source, Cargo target, independent
    # assertion and original tests. Only the last field identifies retained
    # checks available to the agent.
    name = task["id"]
    record = plan["retained_tests"][name]
    if record != list(CHECKS[name]):
        raise ValueError("different retained test contract")
    retained = record[3]
    actions = load(attempt, "orch" if arm == "baseline" else arm, 1)
    calls = calls_in_order(attempt / "meter/turn-1.jsonl")
    try:
        # Tool completion order within one model response says nothing about
        # what the model observed when it proposed another action in it.
        ordered = [
            replace(action, start=i, end=i)
            for i, (_, _, batch) in enumerate(matched(calls, actions), 1)
            for action in batch
        ]
    except ValueError as error:
        # E.g. an unexecuted proposal on the last step. Never infer an edit
        # boundary from a partial trace or discard the independent verdict.
        return {"reproduction": None, "reproduction_pending": str(error)}
    sensitive = read(pair)["fault"]["failed"] if detected is True else []
    return {
        "reproduction": observe_reproduction(
            ordered, task["edits"][0][0], retained, sensitive
        )
    }


def request_gap(plan, row, review, receipts, invoice):
    """A scope hold and an incomplete trace can apply to the same attempt."""
    if plan["panel"] != "reproduction" or not row["usage"]["issues"]:
        return None
    if (
        row["usage"]["issues"] != ["missing request identity"]
        or review.get("incomplete_metering") != sha(receipts)
        or invoice["total_estimated_usd"] is not None
    ):
        raise ValueError("unverified request gap")
    return {"reproduction": None, "reproduction_pending": "incomplete request trace"}


def compare(root, registration, receipts, reviews, pairs):
    root = root.resolve()
    plan = read(root / "plan.json")
    invoice = read(receipts)
    review = read(reviews / "review.json")
    if (
        read(registration)
        != {k: v for k, v in plan.items() if k not in ("started", "config")}
        or plan["source"] != practice.SUITE["revision"]
        or invoice["plan_digest"] != sha(root / "plan.json")
        or invoice["missing"]
        or invoice["recorded"] != 80
        or review["registration"] != sha(registration)
        or review["plan"] != invoice["plan_digest"]
        or (
            invoice.get("total_estimated_usd", 0) is None
            and review.get("incomplete_metering") != sha(receipts)
        )
    ):
        raise ValueError("different study")
    index = {tuple(r["order"]): r for r in review["rows"]}
    order = list(map(tuple, plan["order"]))
    if (
        len(index) != len(review["rows"])
        or len(index) != 80
        or set(index) != set(order)
    ):
        raise ValueError("missing or duplicate behavioral review")
    invoices = dict(zip(order, invoice["attempts"], strict=True))
    results = []
    totals = defaultdict(lambda: defaultdict(Counter))
    for name, task in sensitivity.transfer_tasks(plan).items():
        with tempfile.TemporaryDirectory() as tmp:
            template = Path(tmp).resolve() / "workspace"
            practice.prepare(task, template)
            initial = snapshot(template)[0]
            for entry in order:
                if entry[0] != name:
                    continue
                arm = entry[2]
                row = invoices[entry]
                key = "-".join(map(str, entry))
                f = root / key
                audit = reviews / key
                pair = pairs / key / "checks.json"
                gap = request_gap(plan, row, review, receipts, invoice)
                if plan["panel"] in {"nested", "reproduction"} and confirm_hold(
                    task, f, entry, index[entry], row
                ):
                    if entry != (
                        row["task"],
                        row["repetition"],
                        row["arm"],
                    ) or initial != read(f / "initial.json"):
                        raise ValueError("inconsistent deferred attempt")
                    detected = validate_pair(
                        task, template, f, pairs / key, registration, row
                    )
                    if detected is not None:
                        raise ValueError(
                            "unexpected automatic sensitivity for deferred scope"
                        )
                    flags = {
                        "attempts": 1,
                        "scope_pending": 1,
                        "sensitivity_pending": 1,
                        "delivered": row["delivered"],
                    }
                    totals[name][arm].update(flags)
                    results.append(
                        {
                            "order": list(entry),
                            **flags,
                            "pending": index[entry]["pending"],
                            "delta": index[entry]["delta"],
                            "behavior": None,
                            "detected": None,
                            "all_three": None,
                            "behavior_receipt": None,
                            "sensitivity_receipt": sha(pair),
                            **(
                                gap
                                or reproduction_evidence(
                                    plan, task, f, arm, pair, detected
                                )
                            ),
                        }
                    )
                    continue
                record = read(audit / "checks.json")
                raw = audit / "cargo.log"
                outcome = verify(record["exit"], raw.read_text(), name)
                if (
                    entry != (row["task"], row["repetition"], row["arm"])
                    or initial != read(f / "initial.json")
                    or sha(f / "result.json") != row["result_digest"]
                    or read(f / "result.json")["delivered"] != row["delivered"]
                    or record["task"] != name
                    or record["driver"] != plan["sources"]["diagnosis_checks.py"]
                    or record["probe"] != plan["checks"][name]
                    or not record["delta"]
                    == index[entry]["delta"]
                    == sha(f / "turn-1/delta.json")
                    or not record["log"] == index[entry]["log"] == sha(raw)
                    or index[entry]["receipt"] != sha(audit / "checks.json")
                    or index[entry]["verified"] != outcome["verified"]
                    or index[entry]["exit"] != outcome["exit"]
                    or any(record[k] != v for k, v in outcome.items())
                ):
                    raise ValueError("inconsistent transfer evidence")
                detected = validate_pair(
                    task, template, f, pairs / key, registration, row
                )
                evidence = gap or reproduction_evidence(
                    plan, task, f, arm, pair, detected
                )
                observations = {}
                if gap is None:
                    actions = load(f, "orch" if arm == "baseline" else arm, 1)
                    calls = calls_in_order(f / "meter/turn-1.jsonl")
                    obs = observe(actions, calls, task["edits"][0][2])
                    observations = {
                        "source_in_three": obs["early_source"],
                        "source_before_edit": obs["source_before_edit"],
                    }
                both = row["delivered"] and outcome["verified"]
                flags = {
                    "attempts": 1,
                    **observations,
                    "delivered": row["delivered"],
                    "behavior": outcome["verified"],
                    "detected": detected is True,
                    "all_three": both and detected is True,
                }
                if plan["panel"] in {"nested", "reproduction"}:
                    flags["sensitivity_pending"] = detected is None
                totals[name][arm].update(flags)
                if detected is None:
                    flags["detected"] = flags["all_three"] = None
                results.append(
                    {
                        "order": list(entry),
                        **flags,
                        "behavior_receipt": index[entry]["receipt"],
                        "sensitivity_receipt": sha(pair),
                        **evidence,
                    }
                )
    return {
        "scope": "Development diagnosis only. Delivery, independent behavior and submitted regression sensitivity. Excludes root cause, actual verification and scope review. No task credit.",
        "registration": sha(registration),
        "invoice": sha(receipts),
        "review": sha(reviews / "review.json"),
        "collector": sha(Path(__file__)),
        "totals": totals,
        "rows": results,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "receipts", "reviews", "pairs", "output"):
        parser.add_argument(key, type=Path)
    args = vars(parser.parse_args())
    output = args.pop("output")
    save(output, compare(**args))
