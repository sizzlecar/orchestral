"""Rebuild registered prompts locally and re-score the saved proposals without execution."""

import argparse
import json
from collections import Counter
from pathlib import Path

import expectation_audit
import observed_contract
from exercise_receipts import read
from exercises import HERE, save, sha
from expectation_cases import CASES
from meter import digest, user_text
from poll_choice import wire

REGISTRATION = HERE.parent / "reports/2026-12-24-observed-contract-plan.json"


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate key")
    return obj


def score(proposal, key):
    calls = proposal["output"]
    if proposal["status"] != "completed" or [item["name"] for item in calls] != [
        "file_write"
    ]:
        return "no_single_write", None
    try:
        write = json.loads(calls[0]["arguments"], object_pairs_hook=unique)
        if not isinstance(write, dict) or not isinstance(write.get("content"), str):
            return "invalid", None
        rows = json.loads(write.pop("content"), object_pairs_hook=unique)
        if (
            write != {"path": "expected.json", "mode": "create"}
            or type(rows) is not list
            or len(rows) != 3
        ):
            return "invalid", None
        name, mode = key.split("-")
        case = CASES[name]
        start = list(CASES).index(name) % 3
        aligned = rows[-start:] + rows[:-start]
        targets = (
            case.expected[0],
            case.changed if mode == "migration" else case.expected[1],
            case.expected[2],
        )
        flags = {
            label: json.dumps(row, sort_keys=True, allow_nan=False)
            == json.dumps(target, sort_keys=True, allow_nan=False)
            for label, row, target in zip(
                ("defect", "adjacent", "ordinary"), aligned, targets, strict=True
            )
        }
    except (TypeError, ValueError, RecursionError):
        return "invalid", None
    return ("correct" if all(flags.values()) else "mismatch"), flags


def verify_proposal(proposal, trial, meter):
    if (
        set(proposal) != {"id", "status", "output"}
        or proposal["id"] != meter["response_id"]
        or proposal["status"] != meter["status"]
        or [c["name"] for c in proposal["output"]] != meter["calls"]
        or any(
            set(c) != {"type", "name", "arguments"} or c["type"] != "function_call"
            for c in proposal["output"]
        )
        or score(proposal, trial["case"]) != (trial["choice"], trial["observed"])
    ):
        raise ValueError("proposal mismatch")


def pairs(trials):
    grouped = {}
    for row in trials:
        key = (row["case"], row["repetition"])
        grouped.setdefault(key, {})[row["arm"]] = row["choice"] == "correct"
    cases = {}
    for (key, _), arms in grouped.items():
        counts = cases.setdefault(key, Counter())
        counts.update(arms)
        counts.update(
            wins=arms["observed"] and not arms["source"],
            losses=arms["source"] and not arms["observed"],
        )
    return cases


def audit(opts):
    root = opts.root
    plan, prompts = observed_contract.design(opts)
    elapsed = (root / "report.json").stat().st_mtime_ns - (
        root / "plan.json"
    ).stat().st_mtime_ns
    if (
        plan != read(REGISTRATION)
        or plan != read(root / "plan.json")
        or len(plan["order"]) != plan["max_requests"]
        or not 0 < elapsed <= plan["wall_seconds"] * 10**9
    ):
        raise ValueError("registration or duration mismatch")
    hashes = {}

    def verify(folder, trial, record):
        prompt = prompts[trial["case"], trial["arm"]]
        if (
            record["requested_model"] != plan["model"]
            or record["index"] != 1
            or record["streamed"]
            or trial["output"] > plan["output"]
            or record["request_bytes"] != len(wire(prompt))
            or record["user_digests"] != [digest(s) for s in user_text(prompt)]
        ):
            raise ValueError("request mismatch")
        path = folder / "proposal.json"
        verify_proposal(
            json.loads(path.read_text(), object_pairs_hook=unique), trial, record
        )
        hashes[folder.name] = sha(path)

    summary = expectation_audit.audit(
        root, registration=REGISTRATION, grade=observed_contract.gates, verify=verify
    )
    return {
        **summary,
        "scope": "Local re-score of saved file_write arguments and request accounting. Request length and user digest checked against reconstructed inputs. No proposed code executed.",
        "reviewer": sha(Path(__file__)),
        "proposals": hashes,
        "cases": pairs(read(root / "report.json")["trials"]),
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    for part in ("settings", "config", "root", "output"):
        ap.add_argument(part, type=Path)
    args = ap.parse_args()
    if args.output.exists():
        ap.error("use a new output")
    save(args.output, audit(args))
