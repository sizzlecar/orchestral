"""Reconcile first edit proposals and check the proposed replacements against original bytes."""

import argparse
import json
from collections import Counter
from pathlib import Path

import array_schema as study
from exercise_receipts import read
from exercises import HERE, save, sha
from expectation_audit import check_study
from meter import digest, user_text
from observed_audit import unique
from poll_choice import wire

REGISTRATION = HERE.parent / "reports/2026-12-24-array-schema-plan.json"


def exact_result(proposal, case, arm):
    _, target, _, source, replacements = case
    if proposal["status"] != "completed" or [c["name"] for c in proposal["output"]] != [
        "file_edit"
    ]:
        return None
    try:
        args = json.loads(proposal["output"][0]["arguments"], object_pairs_hook=unique)
        if not isinstance(args, dict) or args.pop("path", None) != target:
            return None
        if set(args) == {"edits"}:
            edits = args["edits"]
        elif arm == "current":
            edits = [args]
        else:
            return None
        if not isinstance(edits, list) or not edits:
            return None
        original = source.encode()
        spans = []
        for e in edits:
            if (
                not isinstance(e, dict)
                or set(e) != {"old_text", "new_text"}
                or any(type(t) is not str for t in e.values())
            ):
                return None
            old = e["old_text"].encode()
            start = original.find(old)
            if not old or start < 0 or start != original.rfind(old):
                return None
            spans.append((start, start + len(old), e["new_text"].encode()))
        actual = original
        boundary = len(original)
        for start, end, new in sorted(spans, reverse=True):
            if end > boundary:
                return None
            actual = actual[:start] + new + actual[end:]
            boundary = start
        expected = original
        for old, new in replacements:
            expected = expected.replace(old.encode(), new.encode(), 1)
        if actual == expected:
            return "single" if len(edits) == 1 else "batch"
    except (TypeError, ValueError, RecursionError):
        return None
    return None


def audit(args):
    plan, bodies = study.design(args)
    root = args.root
    elapsed = (root / "report.json").stat().st_mtime_ns - (
        root / "plan.json"
    ).stat().st_mtime_ns
    if (
        plan != read(REGISTRATION)
        or plan != read(root / "plan.json")
        or len(plan["order"]) != plan["max_requests"]
        or not 0 < elapsed <= plan["wall_seconds"] * 10**9
    ):
        raise ValueError("changed design or duration")
    hashes = {}
    counts = {k: Counter() for k in study.ARMS}

    def verify(folder, t, r):
        path = folder / "proposal.json"
        proposal = json.loads(path.read_text(), object_pairs_hook=unique)
        key, arm = t["case"], t["arm"]
        body = bodies[key, arm]
        if (
            r["requested_model"] != plan["model"]
            or r["index"] != 1
            or r["streamed"]
            or t["output"] > plan["output"]
            or r["request_bytes"] != len(wire(body))
            or r["user_digests"] != [digest(s) for s in user_text(body)]
            or proposal["id"] != r["response_id"]
            or proposal["status"] != r["status"]
            or [c["name"] for c in proposal["output"]] != r["calls"]
            or any(c["type"] != "function_call" for c in proposal["output"])
            or study.grade(proposal, key, arm) != (t["choice"], t["detail"])
            or exact_result(proposal, study.BY_NAME[key], arm)
            != (t["choice"] if t["choice"] in study.EXACT else None)
        ):
            raise ValueError("unreconciled proposal")
        hashes[folder.name] = sha(path)
        counts[arm].update([t["choice"]])
        counts[arm].update(input=t["input"], cached=t["cached"], output=t["output"])

    gates = check_study(root, REGISTRATION, study.gates, verify)
    return {
        "scope": "First proposal only. Local byte replay, no tool dispatch. Failures include other tools and mixed calls.",
        "driver": sha(Path(__file__)),
        "report": sha(root / "report.json"),
        "counts": counts,
        "gates": gates,
        "proposals": hashes,
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for arg in ("settings", "config", "root", "output"):
        p.add_argument(arg, type=Path)
    args = p.parse_args()
    if args.output.exists():
        p.error("use a fresh output path")
    save(args.output, audit(args))
