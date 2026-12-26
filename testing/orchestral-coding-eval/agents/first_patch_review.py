"""Offline review of 12 public first-batch proposals. No generated code is run.

Run python3 -B first_patch_review.py proposals packaged_cli agent-config.yaml.
Requires PyYAML and permission for the existing local loopback fixture.
"""

import json
import sys
import tempfile
from collections import Counter
from pathlib import Path

import first_patch_context as trial
from a_source_ranges import seeded
from exercise_receipts import read
from exercises import HERE, sha
from idle_apply import _replay
from idle_choice import check_response
from meter import PRICES, quote, reservation
from native_evidence import ledger_check
from patch_context_replay import hunks, parts
from score import read_lines
from verification_sensitivity import BASE, CATALOG, CROSS

CORE = "core/orchestral-core/src/project_instructions.rs"
PLUGIN = "plugins/orchestral-project-instructions-fs/src/lib.rs"
FILES = {CORE, PLUGIN}
PLAN = "1247889505487fc180bb9e9bd0c97ed440a727d512725fb7795d191b32bcf4b6"
RECEIPTS = "6a1547a2814207bf468e8486744aa1d57fb2aa04316e8ecb93e552312d78cf80"
CONFIG = "5147cd79301675b474b9daefa6a9c5e85060b3e14b54da9ca9f3acdd4c136a96"


def approved(calls, move):
    """Only a single allowlisted update can enter the packaged edit sandbox."""
    if not calls or any(c["name"] not in {"apply_patch", "file_edit"} for c in calls):
        return None, False
    (call,) = calls
    assert set(call) == {"name", "arguments"}
    args = json.loads(call["arguments"])
    if call["name"] == "file_edit":
        assert set(args) == {"path", "old_text", "new_text"} and args["path"] in FILES
        assert all(isinstance(v, str) and v for v in args.values())
        context = args["path"] == PLUGIN and move in args["old_text"].splitlines()
    else:
        assert set(args) == {"patch"} and isinstance(args["patch"], str)
        assert "\r" not in args["patch"] and "\x00" not in args["patch"]
        updates = parts(args["patch"])
        assert updates and set(updates) <= FILES
        context = False
        for name, (operation, lines) in updates.items():
            assert operation == "Update" and all(
                line == "@@" or line.startswith((" ", "+", "-")) for line in lines
            )
            changes = hunks(lines)
            assert changes and all(old and new for old, new in changes)
            if name == PLUGIN:
                context = any(move in old for old, _ in changes)
    return (call["name"], call["arguments"]), context


def validate(root, cli, cfg, move):
    assert sha(root / "plan.json") == PLAN and sha(root / "receipts.json") == RECEIPTS
    plan = read(root / "plan.json")
    receipts = read(root / "receipts.json")
    assert plan == receipts["plan"] and plan["order"] == trial.ORDER
    assert plan["model"] == trial.MODEL and plan["output"] == trial.OUTPUT
    assert plan["usd_cap"] == trial.CAP and plan["hint"] == trial.HINT
    assert all(
        sha(HERE / name) == expected for name, expected in plan["drivers"].items()
    )
    package = read(trial.PACKAGE)["package"]
    assert package["revision"].startswith("b8f9041f")
    assert (
        sha(cli) == package["executable_sha256"] == plan["cli"] and sha(cfg) == CONFIG
    )
    rows = []
    jobs = []
    for (case, rep, arm), receipt in zip(trial.ORDER, receipts["trials"], strict=True):
        dest = root / f"{case}-{rep}-{arm}"
        log = dest / "meter.jsonl"
        path = dest / "proposals.json"
        assert sha(log) == receipt["receipt"] and sha(path) == receipt["proposals"]
        calls = read(path)
        (row,) = read_lines(log)
        check_response(row)
        assert read_lines(dest / "meter.starts") == [{"id": row["id"], "index": 1}]
        assert row["requested_model"] == row["model"] == trial.MODEL
        assert row["route"] == plan["route"] and row["status"] == "completed"
        assert row["calls"] == [c["name"] for c in calls]
        assert receipt == {
            "case": case,
            "rep": rep,
            "arm": arm,
            "status": row["status"],
            "calls": row["calls"],
            "usage": row["usage"],
            "ms": row["ms"],
            "usd": row["estimated_usd"],
            "receipt": sha(log),
            "proposals": sha(path),
        }
        assert row["usage"]["output_tokens"] <= trial.OUTPUT
        assert row["rates"] == list(PRICES[trial.MODEL])
        assert quote(trial.MODEL, row["usage"]) == row["estimated_usd"]
        assert reservation(trial.MODEL, trial.OUTPUT) == row["reserved_usd"]
        rows.append(row)
        script, context = approved(calls, move)
        jobs.append(
            (
                script,
                {
                    "case": case,
                    "rep": rep,
                    "arm": arm,
                    "context": context,
                    "receipt": sha(log),
                    "proposal": sha(path),
                    "usd": row["estimated_usd"],
                    "inputs": row["usage"]["input_tokens"],
                    "outputs": row["usage"]["output_tokens"],
                },
            )
        )
    for field in ("id", "provider_request_id", "response_id"):
        assert len({r[field] for r in rows if r[field]}) == len(rows) == 12
    total = ledger_check(read_lines(root / "ledger.jsonl"), rows, trial.CAP)
    assert total == receipts["estimated_usd"]
    return jobs, total


def replay(script, cli, cfg, initial):
    if script is None:
        return dict(initial)
    name, raw = script
    with tempfile.TemporaryDirectory() as temp:
        base = Path(temp).resolve()
        work = base / "workspace"
        for path, text in initial.items():
            dest = work / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(text)
        (action,) = _replay(cli, cfg, base, work, [script])
        assert (
            action.tool == name
            and action.args == json.loads(raw)
            and action.error is False
        )
        assert not any(p.is_symlink() for p in work.rglob("*"))
        assert {
            p.relative_to(work).as_posix() for p in work.rglob("*") if p.is_file()
        } == FILES
        return {path: (work / path).read_bytes().decode() for path in FILES}


def summarize(rows):
    return {
        "attempts": len(rows),
        "categories": Counter(r["category"] for r in rows),
        "exact": sum(r["category"] == "exact" for r in rows),
        "context": sum(r["context"] for r in rows),
        "input_tokens": sum(r["inputs"] for r in rows),
        "output_tokens": sum(r["outputs"] for r in rows),
    }


def review(root, cli, cfg):
    if not __debug__:
        raise ValueError("enable assertions")
    catalog = read(CATALOG)
    assert catalog["base_commit"] == BASE
    (task,) = [t for t in catalog["tasks"] if t["id"] == CROSS]
    initial = seeded(task, BASE)
    reference = seeded(
        {"mutations": [dict(m, after=m["before"]) for m in task["mutations"]]}, BASE
    )
    assert set(initial) == set(reference) == FILES
    move = initial[PLUGIN].splitlines()[107]
    assert "String::from_utf8(bytes)" in move
    reset = "                remaining = self.config.max_bytes;"
    assert initial[PLUGIN].count(reset) == 1 and initial[PLUGIN].count(move) == 1
    misuse = initial[PLUGIN].replace(
        reset, "                remaining -= bytes.len() as u64;"
    )
    variant = (
        initial[PLUGIN]
        .replace(
            move, "                let document_bytes = bytes.len() as u64;\n" + move
        )
        .replace(reset, "                remaining -= document_bytes;")
    )
    jobs, total = validate(root, cli, cfg, move)
    rows = []
    for script, row in jobs:
        after = replay(script, cli, cfg, initial)
        if after == reference:
            category = "exact"
        elif after == initial:
            category = "no_edit"
        elif after[CORE] == reference[CORE] and after[PLUGIN] == misuse:
            category = "read_after_move"
        elif after[CORE] == reference[CORE] and after[PLUGIN] == variant:
            category = "equivalent_length_saved"
        elif after[CORE] == reference[CORE] and after[PLUGIN] == initial[PLUGIN]:
            category = "core_only"
        else:
            raise ValueError("unreviewed variant")
        rows.append(
            dict(
                row,
                category=category,
                replayed=script is not None,
                core_exact=after[CORE] == reference[CORE],
                plugin_exact=after[PLUGIN] == reference[PLUGIN],
            )
        )
    groups = {
        arm: summarize([r for r in rows if r["arm"] == arm])
        for arm in ("base", "context")
    }
    cases = {
        c: {
            a: summarize([r for r in rows if r["arm"] == a and r["case"] == c])
            for a in groups
        }
        for c in ("compiled", "corrected")
    }
    proposed, control = groups["context"], groups["base"]
    selected = (
        proposed["exact"] >= 5
        and proposed["exact"] >= control["exact"] + 2
        and proposed["context"] > control["context"]
        and all(g["context"]["exact"] >= g["base"]["exact"] for g in cases.values())
    )
    return {
        "scope": "First batch only, two histories of one public repair. Packaged editor with local canned responses and execution disabled. Non-edit batches skipped in full. Both reference files compared byte-for-byte. The sole equivalent variant records the byte count before consuming the vector and subtracts it after the unchanged empty-content check. Static classification only. No proposed code compiled or run. No release credit.",
        "revision": read(trial.PACKAGE)["package"]["revision"],
        "task": CROSS,
        "base": BASE,
        "plan": PLAN,
        "receipts": RECEIPTS,
        "package": sha(trial.PACKAGE),
        "config": CONFIG,
        "cli": sha(cli),
        "ledger": sha(root / "ledger.jsonl"),
        "catalog": sha(CATALOG),
        "driver": sha(Path(__file__)),
        "helpers": {
            n: sha(HERE / n)
            for n in (
                "idle_apply.py",
                "patch_context_replay.py",
                "a_source_ranges.py",
                "native_evidence.py",
            )
        },
        "estimated_usd": total,
        "cap": trial.CAP,
        "groups": groups,
        "histories": cases,
        "selected": selected,
        "rows": rows,
    }


if __name__ == "__main__":
    print(json.dumps(review(*(Path(v) for v in sys.argv[1:])), indent=2))
