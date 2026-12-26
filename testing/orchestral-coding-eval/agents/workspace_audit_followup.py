"""Reconcile single-client public DevAudit follow-ups, including early denials."""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import workspace_audit_review
from action_trace import load
from exercise_receipts import delivered, read
from exercise_stage import reconcile
from exercises import save, sha, tally
from meter import digest
from native_evidence import final_text
from response_rounds import matched
from score import calls_in_order
from workspace_audit_candidate import BASE, OUT, TASK, validate
from workspace_audit_review import trace


def issued_edits(batch):
    # Rejected patch paths are only proposals. Keep them in the denial ledger
    # and leave the frozen parser strict for all dispatched edits.
    return original_paths(
        [
            a
            for a in batch
            if not (
                a.error
                and a.result.get("code") in {"approval_denied", "run_restricted"}
            )
        ]
    )


original_paths = workspace_audit_review.paths


def audit(root, name, identity):
    out = root / name
    folder = out / OUT
    prior = root / "first/live" / OUT
    old = validate(root / "first", BASE)
    assert sha(out / "plan.json") == identity
    plan = read(out / "plan.json")
    assert plan["settings"] == sha(out / "settings.json")
    assert (
        plan["source"] == BASE
        and plan["require"] == old["require"]
        and plan["limits"] == old["limits"]
    )
    assert plan["config"] == sha(root / "first/live/config-32.yaml")
    assert sha(folder / "initial.json") == sha(prior / "initial.json")
    assert all(sha(Path(__file__).with_name(k)) == v for k, v in plan["checks"].items())
    manifest = read(folder / "meter/manifest.json")
    origin = read(prior / "meter/manifest.json")
    assert manifest["binary"]["sha256"] == plan["binary"]
    for key in origin.keys() - {"session", "binary"}:
        assert origin[key] == manifest[key]
    assert origin["session"] != manifest["session"]
    result = read(folder / "result.json")
    t = result["turns"][0]
    assert len(result["turns"]) == 1 and result["client"] == "orch"
    receipt = tally(folder / "meter", 1, manifest["model"], set())
    assert result["usage"] == receipt and not receipt["issues"]
    raw = calls_in_order(folder / "meter/turn-1.jsonl")
    paid = [r for r in raw if "reserved_usd" in r]
    usd = reconcile(out / "ledger.jsonl", paid, plan["cap"])
    assert abs(receipt["usd"] - usd) < 1e-10
    details = []
    for _, r, group in matched(raw, load(folder, "orch", 1)):
        details.append(
            {
                "step": r["index"],
                "tools": [a.tool for a in group],
                "denied": [
                    a.tool
                    for a in group
                    if a.error and a.result.get("code") == "approval_denied"
                ],
                "restricted": [
                    a.tool
                    for a in group
                    if a.error and a.result.get("code") == "run_restricted"
                ],
            }
        )
    replay = read(root / (name + "-grade") / (OUT + ".json"))
    assert replay["delta"] == sha(folder / "turn-1/delta.json")
    assert sha(root / "qualified.json") == old["qualification"]
    assert set(replay["checks"]) == set(
        read(root / "qualified.json")["runs"]["both"]["checks"][0]
    )
    ran = delivered(folder, TASK, result)
    edits = any(k.startswith("src/") for k in replay["changes"])
    with patch.object(workspace_audit_review, "paths", issued_edits):
        timeline = trace(folder, "orch", replay) if edits else None
    if "followup" in plan:
        assert plan["followup"]["prior"] == sha(root / "candidate/plan.json")
    automated = all(
        [
            ran,
            "followup" not in plan
            or not any(a["denied"] or a["restricted"] for a in details),
            replay["regressions"],
            replay["same_list"],
            all(replay["checks"].values()),
            bool(
                timeline
                and timeline["reproduced_before_production"]
                and timeline["confirmed_after_last_edit"]
            ),
        ]
    )
    return {
        "plan": plan,
        "identity": identity,
        "elapsed_ms": t["elapsed_ms"],
        "status": result["status"],
        "delivered_within_limits": ran,
        "automated": automated,
        "actions": details,
        "trace": timeline,
        "replay": replay,
        "usage": receipt,
        "reviewer": sha(Path(__file__)),
        "ledger": sha(out / "ledger.jsonl"),
        "journal": sha(folder / "meter/turn-1.session"),
        "reply": digest(final_text("orch", (folder / "turn-1/stdout.txt").read_text())),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    root, name, identity, dest = sys.argv[1:]
    doc = audit(Path(root), name, identity)
    assert not any(
        s in json.dumps(doc)
        for s in ["/Users/", "/private/", "127.0.0.1:", "/var/folders/"]
    )
    print(
        doc["automated"],
        sum(doc["replay"]["checks"].values()),
        [a["step"] for a in doc["actions"] if a["denied"]],
    )
    save(Path(dest), doc)
