"""Reconcile three native traces, independent CLI probes, and regression mutations."""

import json
import re
import sys
from pathlib import Path
from unittest.mock import patch

from action_trace import executions, load
from caller_comparison import timing
from exercise_receipts import collect, read
from exercises import HERE, practice, save, sha
from meter import digest
from native_evidence import final_text
from response_rounds import matched
from score import calls_in_order
from workspace_audit_fixture import TASK
from workspace_audit_trial import validate


def paths(batch):
    names = []
    for a in batch:
        if a.tool == "apply_patch":
            content = a.args.get("patch", a.args.get("patchText", ""))
            names.extend(
                re.findall(
                    r"^\*\*\* (?:Add|Update|Delete) File: (.+)$", content, re.MULTILINE
                )
            )
        elif a.tool in {"file_edit", "file_write", "edit", "write"}:
            names.append(a.args.get("path", a.args.get("filePath", "")))
    return [re.search(r"(?:^|/)((?:tests|src)/[^/]+\.rs)$", n)[1] for n in names]


def trace(folder, client, replay):
    log = folder / "meter/turn-1.jsonl"
    raw = calls_in_order(log)
    actions = load(folder, client, 1)
    turn = read(folder / "result.json")["turns"][0]
    times = timing(log, raw, turn["elapsed_ms"])
    rows = []
    for phase, r, batch in matched(raw, actions):
        shell = []
        for cmd in executions(batch):
            text = cmd.stdout + cmd.stderr
            result = {
                "digest": digest(cmd.command),
                "exit": cmd.exit_code,
                "error": cmd.tool_error,
                "temp_denial": "mktemp: mkdtemp failed" in text
                and "Operation not permitted" in text,
                "full_test": bool(
                    re.search(r"(?:^|&& )cargo test --locked$", cmd.command.strip())
                ),
                "passed": re.findall(r"^test (\S+) \.\.\. ok$", text, re.MULTILINE),
                "failed": re.findall(r"^test (\S+) \.\.\. FAILED$", text, re.MULTILINE),
                "compile": re.findall(r"error\[(E[0-9]+)\]", text),
                "fmt_diff": "cargo fmt" in cmd.command and "Diff in " in text,
                "reproduction": (
                    " audit --json" in cmd.command
                    and " list" in cmd.command
                    and '"total_bytes"' in text
                    and cmd.exit_code == 0
                ),
            }
            shell.append(result)
        t = r["timing_ns"]
        rows.append(
            {
                "step": r["index"],
                "phase": phase,
                "tools": r["calls"],
                "upstream_ns": t["eof"] - t["upstream"],
                "edits": paths(batch),
                "shell": shell,
            }
        )
    edits = [r["step"] for r in rows if r["edits"]]
    first = min(
        r["step"] for r in rows if any(p.startswith("src/") for p in r["edits"])
    )
    reproduced = [
        r["step"]
        for r in rows
        if r["step"] < first
        and any(c["reproduction"] or c["failed"] for c in r["shell"])
    ]
    verified = [
        r["step"]
        for r in rows
        if r["step"] > max(edits)
        and any(
            c["full_test"]
            and c["exit"] == 0
            and not c["error"]
            and sorted(c["passed"]) == sorted(replay["submission"]["cases"])
            for c in r["shell"]
        )
    ]
    answer = final_text(client, (folder / "turn-1/stdout.txt").read_text())
    return {
        "journal": sha(log.with_suffix(".session")),
        "meter": sha(log),
        "reply": digest(answer),
        "initial": sha(folder / "initial.json"),
        "elapsed_ms": turn["elapsed_ms"],
        "timing_ns": times,
        "steps": rows,
        "first_production_edit": first,
        "reproduced_before_production": reproduced,
        "confirmed_after_last_edit": verified,
    }


def summarize(root, identity):
    trial = root / "first"
    meta = validate(trial, identity)
    controls = read(root / "qualified.json")
    assert sha(root / "qualified.json") == meta["qualification"]
    live = trial / "live"
    plan = read(live / "plan.json")
    assert plan["order"] == meta["order"]
    c = plan["campaign"]
    assert c["settings"]["32"] == sha(trial / "settings.json")
    assert c["config"]["32"] == sha(live / "config-32.yaml")
    assert c["usd_cap"] == meta["cap"] and c["seconds"] == meta["seconds"]
    assert sha(live / "ledger.jsonl") == sha(trial / "ledger.jsonl")
    with patch.dict(practice.TASKS, {TASK["id"]: TASK}):
        data = collect(live)
    assert data["metering_complete"] and data["clients"] == meta["clients"]
    assert (
        data["contract"]["model"] == meta["model"]
        and data["contract"]["reasoning"] == meta["effort"]
    )
    assert data["recorded"] == 3 and not data["missing"]
    for row in data["attempts"]:
        client = row["client"]
        folder = live / f"DevAudit-1-{client}"
        replay = read(root / "grade" / (folder.name + ".json"))
        assert replay["delta"] == sha(folder / "turn-1/delta.json")
        assert set(replay["checks"]) == set(controls["runs"]["both"]["checks"][0])
        assert read(folder / "meter/manifest.json")["route"] == meta["route"]
        details = trace(folder, client, replay)
        automated = all(
            (
                row["delivered_within_limits"],
                replay["regressions"],
                replay["same_list"],
                all(replay["checks"].values()),
                details["confirmed_after_last_edit"],
                details["reproduced_before_production"],
            )
        )
        row.update(replay=replay, trace=details, automated=automated)
    assert len({r["trace"]["initial"] for r in data["attempts"]}) == 1
    data.update(
        scope=meta["scope"],
        design=meta,
        registration=identity,
        ledger=sha(live / "ledger.jsonl"),
        qualification=controls["runs"],
        review={
            n: sha(HERE / n)
            for n in (
                "workspace_audit_review.py",
                "workspace_audit_replay.py",
                "action_trace.py",
                "caller_comparison.py",
                "response_rounds.py",
            )
        },
    )
    return data


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    root, identity, out = sys.argv[1:]
    result = summarize(Path(root).resolve(), identity)
    clean = json.dumps(result, ensure_ascii=False)
    assert not any(
        s in clean for s in ("/Users/", "/private/", "/var/folders/", "127.0.0.1:")
    )
    save(Path(out), result)
