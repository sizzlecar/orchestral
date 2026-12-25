"""Replay the Dec 26 submissions with only the mutant timeout handling changed."""

import sys
from pathlib import Path

from boundary_repairs import PLAN, audit, read, read_lines, register, save, sha

REGISTRATION = "1b09458455750cd8efd0071f79ce72f790b0546f48d7c7e0ca65e1238feb35f3"
REVIEW = "133ba116f4c4b037378e84c14a9a86325043cf0f35c1ed31de19b88f6384ab54"


def replay():
    if not __debug__ or sha(PLAN) != REGISTRATION:
        raise ValueError("requires original registration and enabled assertions")
    original = read(PLAN)
    plan, _, _ = register()
    name = "interface_review.py"
    if plan["sources"][name] != REVIEW:
        raise ValueError("unexpected grader")
    plan["sources"][name] = original["sources"][name]
    if plan != original:
        raise ValueError("other changes since registration")
    result = audit(original)
    requests = [
        r for f in Path("live").glob("*/*/meter/turn-1.jsonl") for r in read_lines(f)
    ]
    if len(requests) != sum(g["requests"] for g in result["groups"].values()):
        raise ValueError("inventory")
    for field in ("id", "provider_request_id", "response_id"):
        ids = [r[field] for r in requests]
        if not all(ids) or len(set(ids)) != len(ids):
            raise ValueError(field)
    result["offline_review"] = {
        "scope": "A timeout on a single-defect test run was fatal to the original grader. Classify it as no detection, preserve all other checks. No client was rerun.",
        "updated_interface_review": REVIEW,
    }
    return result


if __name__ == "__main__":
    save(Path(sys.argv[1]), replay())
