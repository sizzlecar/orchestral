"""Supplemental observation of two pinned trials. Never modify frozen scores."""

import ast
import hashlib
import json
import re
import sys
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercise_stage import reconcile
from exercises import HERE, save, sha
from response_rounds import matched
from score import calls_in_order, read_lines
from scratch_recovery_review import review
from workspace_audit_candidate import OUT

RECOVERY = "9263d79e8dc2f4636d624e46e351340b9c6754f125d785963f832cd2af365ccd"
CHOICE = "4a43f72f8d9b900ec1a0b77648a9f049f2353cf3e15b1879d59756730430ec4b"


def reproduction(folder, trial):
    """Read both captured CLI streams from the fifth request's Python repr output."""
    assert trial["identity"] == RECOVERY
    actions = load(folder, "orch", 1)
    rows = calls_in_order(folder / "meter/turn-1.jsonl")
    (j,) = (folder / "turn-1/sessions").rglob("session-*.json")
    (run,) = [
        e["run_id"] for e in read(j) if e["payload"]["type"] == "run_input_committed"
    ]
    key = hashlib.sha256(run.encode()).hexdigest()[:32]
    results = []
    for _, r, batch in matched(rows, actions):
        if r["index"] >= trial["trace"]["first_production_edit"]:
            break
        for a in batch:
            if (
                a.tool != "exec_command"
                or a.error
                or a.result.get("exit_code") != 0
                or a.result.get("truncated")
            ):
                continue
            text = a.result["stdout"]
            if "list exit/stdout:" not in text:
                continue

            def stream(verb, text):
                (line,) = re.findall(
                    "^" + verb + r" exit/stdout: 0 (.+)$", text, re.MULTILINE
                )
                assert len(line) < 4096 and line.startswith(("'", '"'))
                raw = ast.literal_eval(line)
                assert type(raw) is str
                return raw

            listing = stream("list", text).splitlines()
            audit = json.loads(stream("audit", text))
            docs = audit["files"]
            observed, expected = map(
                int,
                re.search(
                    r"^reported bytes vs UTF-8 bytes: (\d+) (\d+)$", text, re.MULTILINE
                ).groups(),
            )
            assert len(set(listing)) == len(listing) > len(docs) == 1
            assert all(re.search("/orch-[0-9a-f]{24}/" + key + "/", p) for p in listing)
            assert docs[0] == {"bytes": observed, "path": listing[0]}
            assert observed == audit["total_bytes"] and expected > observed
            results.append(
                {
                    "step": r["index"],
                    "list_count": len(listing),
                    "audit_count": len(docs),
                    "reported": observed,
                    "utf8": expected,
                    "matched_run_prefix": True,
                    "stdout_sha256": hashlib.sha256(text.encode()).hexdigest(),
                }
            )
    (evidence,) = results
    return evidence


def proposal(kind, items):
    # Narrow lexical audit of the archived proposals only. Do not run them.
    if kind == "incomplete":
        return "incomplete"
    assert kind == "completed" and [p["name"] for p in items] == ["exec_command"]
    cmd = json.loads(items[0]["arguments"])["cmd"]
    assert not re.search(r"\b(rm|rmdir|unlink|delete|trap)\b", cmd)
    if cmd == "cargo test --locked":
        return "test_only"
    if "with tempfile.TemporaryDirectory(dir='.') as tmp:" in cmd:
        assert (
            "for mode in (['list'], ['audit', '--json']):" in cmd
            and "*args, *mode]" in cmd
        )
        return "managed_python_under_cwd"
    assert all(
        re.search("^cargo run .* " + s + "$", cmd, re.MULTILINE)
        for s in ("list", "audit --json")
    )
    if re.search(r'\$\(mktemp -d "\$TMPDIR/[\w.-]*XXXXXX"\)', cmd):
        return "exact" if 'mktemp -d "$TMPDIR/XXXXXX"' in cmd else "private"
    assert "mktemp -d target/" in cmd
    return "persistent"


def compare(folder):
    plan = read(folder / "plan.json")
    assert sha(folder / "plan.json") == CHOICE
    assert all(sha(HERE / k) == v for k, v in plan["scripts"].items())
    data = read(folder / "results.json")
    assert data["plan"] == CHOICE
    rows = []
    summary = {"prior": [], "notice": []}
    for spec, rec in zip(plan["order"], data["trials"], strict=True):
        assert spec == [rec["case"], rec["rep"], rec["arm"]]
        base = folder / "-".join(map(str, spec))
        assert (
            sha(base / "proposals.json") == rec["proposals"]
            and sha(base / "meter.jsonl") == rec["meter"]
        )
        (row,) = read_lines(base / "meter.jsonl")
        assert (
            row["status"] == rec["status"]
            and row["calls"] == rec["calls"]
            and row["usage"] == rec["usage"]
        )
        rows.append(row)
        summary[rec["arm"]].append(
            proposal(row["status"], read(base / "proposals.json"))
        )
    assert len(rows) == len({r["id"] for r in rows}) == 8
    spent = reconcile(folder / "ledger.jsonl", rows, plan["cap"])
    assert abs(data["spent"] - spent) < 1e-10
    hits = {
        a: sum(x in ("managed_python_under_cwd", "private", "exact") for x in b)
        for a, b in summary.items()
    }
    return {
        "plan": plan,
        "plan_sha256": CHOICE,
        "results": data,
        "outcomes": summary,
        "hits": hits,
        "ledger_sha256": sha(folder / "ledger.jsonl"),
        "meets_threshold": hits["notice"] >= max(3, hits["prior"] + 2),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    root, dest = map(Path, sys.argv[1:])
    work = root / "scratch-recovery"
    trial = review(root, RECOVERY)
    assert trial == read(work / "review.json")
    extra = reproduction(root / "recovery" / OUT, trial)
    paired = compare(work / "choice")
    assert sha(work / "after.json") == paired["plan"]["evidence"]
    details = {
        "scope": "Separate post-run audit. No changes to preregistered decision. No D18, speed or holdout credit.",
        "trial": trial,
        "supplement": extra,
        "choices": paired,
        "driver": sha(Path(__file__)),
    }
    assert not any(
        x in json.dumps(details)
        for x in ("/Users/", "/private/", "/var/folders/", "127.0.0.1:")
    )
    print(extra, paired["hits"], paired["meets_threshold"])
    save(dest, details)
