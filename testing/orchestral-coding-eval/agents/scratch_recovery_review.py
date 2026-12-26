"""Add endpoint and process evidence to frozen public DevAudit grading."""

import hashlib
import json
import re
import sys
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercises import save, sha
from response_rounds import matched
from score import calls_in_order
from workspace_audit_candidate import OUT
from workspace_audit_followup import audit


def private_use(folder):
    actions = load(folder, "orch", 1)
    (journal,) = (folder / "turn-1/sessions").rglob("session-*.json")
    assert sha(journal) == read(folder / "meter/turn-1.session")["journal_sha256"]
    (run,) = [
        r["run_id"]
        for r in read(journal)
        if r["payload"]["type"] == "run_input_committed"
    ]
    key = hashlib.sha256(run.encode()).hexdigest()[:32]
    prefix = re.compile(r"/orch-[a-f0-9]{24}/" + key + r"/")
    failures, roots, matching = [], [], []
    records = calls_in_order(folder / "meter/turn-1.jsonl")
    for _, r, group in matched(records, actions):
        for a in group:
            if a.tool != "exec_command" or a.error:
                continue
            cmd = a.args["cmd"]
            result = a.result
            if result.get("sandbox_backend") not in (None, "macos_seatbelt"):
                continue
            if (
                result.get("sandbox_backend") == "macos_seatbelt"
                and result.get("exit_code") == 1
                and any(
                    re.fullmatch(
                        r"mktemp: mk(?:s|d)temp failed on /.+: (Operation not permitted|Permission denied)",
                        line,
                    )
                    for line in result["stderr"].splitlines()
                )
            ):
                failures.append(r["index"])
            if result.get("exit_code") != 0 or result.get("truncated"):
                continue
            if "$TMPDIR" in cmd or "${TMPDIR" in cmd:
                roots.append(r["index"])
            # Require the two CLI observations in a common execution. A path in
            # cargo test output alone cannot establish where reproduction ran.
            if not (re.search(r"\blist\b", cmd) and "audit --json" in cmd):
                continue
            listed = set()
            audited = set()
            for line in result.get("stdout", "").splitlines():
                if line.startswith("/") and prefix.search(line):
                    listed.add(line)
                if not line.startswith("{"):
                    continue
                try:
                    report = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if "total_bytes" in report:
                    audited.update(
                        item["path"]
                        for item in report.get("files", [])
                        if prefix.search(item["path"])
                    )
            if listed & audited:
                matching.append(r["index"])
    return {
        "mktemp_failures": failures,
        "success_cmd_mentions_tmpdir": roots,
        "list_and_audit_match_run_directory": matching,
        "recovery_observed": any(start < end for start in failures for end in matching),
    }


def review(root, identity):
    out = root / "recovery"
    doc = audit(root, "recovery", identity)
    assert doc["plan"]["runner"] == sha(
        Path(__file__).with_name("workspace_audit_candidate.py")
    )
    followup = doc["plan"]["followup"]
    assert followup["baseline"] == sha(root / "policy/plan.json")
    assert followup["archive"]["executable_sha256"] == doc["plan"]["binary"]
    inventory = read(out / "inventory.json")
    changes = set(inventory["added"] + inventory["modified"] + inventory["removed"])
    clean = (
        not inventory["orchestral_added"]
        and changes == set(doc["replay"]["changes"])
        and all(re.fullmatch("(src|tests)/[^/]+[.]rs", k) for k in changes)
    )
    doc.update(
        inventory=inventory,
        inventory_sha256=sha(out / "inventory.json"),
        scratch=private_use(out / OUT),
        clean=clean,
        accepted=clean and doc["automated"],
    )
    assert not any(
        k in json.dumps(doc)
        for k in ("/Users/", "/private/", "/var/folders/", "127.0.0.1:")
    )
    return doc


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    root, identity, output = sys.argv[1:]
    doc = review(Path(root), identity)
    print(
        doc["automated"],
        doc["accepted"],
        sum(doc["replay"]["checks"].values()),
        doc["scratch"],
        doc["inventory"],
    )
    save(Path(output), doc)
