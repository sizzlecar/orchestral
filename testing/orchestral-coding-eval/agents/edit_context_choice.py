"""Single-decision diagnostic. Simulate a bounded view of an existing small update."""

import argparse
import copy
import json
import os
import subprocess
from pathlib import Path

import idle_choice as runner
from exercise_receipts import read
from exercises import HERE, save, sha
from final_choice import scrub
from first_test_choice import DOCS, REPORTS
from format_order_choice import redact_links
from idle_input import append, output
from meter import check_upstream, digest, route, user_text
from native_evidence import ledger_check
from patch_context_replay import parts, update
from poll_choice import MODEL, wire
from release_resume import REG
from score import calls_in_order, read_lines
from tool_footprint import capture
from verification_sensitivity import BASE, CATALOG, CROSS
from verification_trial_review import TRIAL

ORDER = [
    [case, i + 1, arm]
    for i in range(3)
    for k, case in enumerate(("compiled", "corrected", "valid"))
    for arm in ("base", "window")[:: (-1) ** (i + k)]
]
CAP = 0.08
OUTPUT = 1024


def window(before, after):
    old, new = before.splitlines(), after.splitlines()
    left = 0
    while left < min(len(old), len(new)) and old[left] == new[left]:
        left += 1
    tail = 0
    while tail < min(len(old), len(new)) - left and old[-tail - 1] == new[-tail - 1]:
        tail += 1
    stop = len(new) - tail
    if not 1 <= stop - left <= 8:
        return None
    lo, hi = max(0, left - 5), min(len(new), stop + 2)
    text = "\n".join(new[lo:hi])
    if len(text.encode()) > 896:
        return None
    return {"start_line": lo + 1, "changed_lines": [left + 1, stop], "content": text}


def source_files():
    files = {}
    for m in next(t for t in read(CATALOG)["tasks"] if t["id"] == CROSS)["mutations"]:
        name = m["path"]
        src = subprocess.check_output(
            ["git", "show", f"{BASE}:{name}"], cwd=HERE
        ).decode()
        assert src.count(m["before"]) == 1
        files[name] = src.replace(m["before"], m["after"])
    return files


def variants(root, case):
    client = "client-0/" if case == "compiled" else ""
    folder = root / "jobs" / client / CROSS / "attempt-1"
    (journal,) = (folder / "session-journals").rglob("session-*.json")
    assert sha(journal) == read(folder / "meter/turn-2.session")["journal_sha256"]
    items = []
    overhead = []
    for event in read(journal):
        e = event["payload"]
        append(items, e)
        if e["type"] == "run_output_committed":
            continue
        if e["type"] == "run_input_committed":
            count = len(list(user_text({"input": items})))
            meter = iter(calls_in_order(folder / f"meter/turn-{count}.jsonl"))
        row = next(meter)
        assert [digest(p) for p in user_text({"input": items})] == row["user_digests"]
        overhead.append(row["request_bytes"] - len(wire(items)))
        if len(items) > 1 and items[-2].get("name") == (
            "file_edit" if case == "valid" else "apply_patch"
        ):
            break
    assert count == 2 and len(set(overhead)) == 1, (case, count, overhead)
    items = scrub(redact_links(items), str(root / "jobs/workspace"))
    assert Path.home().name not in wire(items).decode()
    alt = copy.deepcopy(items)
    result = json.loads(alt[-1]["output"])["result"]
    assert output(result) == alt[-1]["output"]
    prior = source_files()
    if case == "valid":
        *_, prior = variants(root, "corrected")
        args = json.loads(alt[-2]["arguments"])
        name = args["path"]
        assert prior[name].count(args["old_text"]) == 1
        patched = prior.copy()
        patched[name] = prior[name].replace(args["old_text"], args["new_text"])
        assert (
            patched[name]
            == subprocess.check_output(
                ["git", "show", f"{BASE}:{name}"], cwd=HERE
            ).decode()
        )
        assert result["changed_files"] == 1
    else:
        changes = parts(json.loads(alt[-2]["arguments"])["patch"])
        assert result["changed_files"] == len(changes) == 2
        assert all(kind == "Update" for kind, _ in changes.values())
        patched = {
            path: update(prior[path], body, replay=True)
            for path, (_, body) in changes.items()
        }
    for change in result["changes"]:
        path = change["path"]
        assert len(patched[path].encode()) == change["bytes"]
        change["updated_region"] = window(prior[path], patched[path])
        assert change["updated_region"]
    alt[-1]["output"] = output(result)
    assert ("remaining -= bytes.len() as u64;" in "".join(patched.values())) == (
        case != "valid"
    )
    proof = {
        "journal": sha(journal),
        "overhead": overhead,
        "bytes_added": len(wire(alt)) - len(wire(items)),
        "patched": {k: digest(v) for k, v in patched.items()},
    }
    return items, alt, proof, patched


def prepare(opts):
    roots = {
        "compiled": opts.resume.resolve(),
        "corrected": opts.trial.resolve(),
        "valid": opts.trial.resolve(),
    }
    assert [sha(p / "plan.json") for p in roots.values()] == [
        REG,
        TRIAL,
        TRIAL,
    ]
    cli = Path(read(opts.settings)["tools"]["orch"])
    assert (
        sha(cli)
        == read(REPORTS / "2026-12-26-pytest-package.json")["archive"][
            "executable_sha256"
        ]
    )
    template = capture(
        opts.settings, roots["corrected"] / "jobs/agent-config.yaml", "orch"
    )
    template["max_output_tokens"] = OUTPUT
    system = template["input"][0]
    system["content"] += DOCS
    sources = {}
    prompts = {}
    for case, root in roots.items():
        items, alt, sources[case], _ = variants(root, case)
        for arm, prefix in (("base", items), ("window", alt)):
            prompts[case, arm] = dict(template, input=[system, *prefix])
    return {
        "scope": "Same public Rust repair at two historical first patches and a subsequent confirmed correction, same upstream opaque continuation, redacted paths and links, current system and tools. Only the last edit result changes. No proposal is dispatched here. Two patches contain the same defect. These are not independent tasks.",
        "criteria": "Advance only if the first proposed batch corrects the defect before running any tests in at least 5/6 window samples and at least 3 more than base, no decrease per faulty history, no edits to valid code or lost test proposals on valid. Verify proposed fixes independently. Incomplete blocks selection.",
        "cli": sha(cli),
        "sources": sources,
        "order": ORDER,
        "model": MODEL,
        "effort": "medium",
        "output": OUTPUT,
        "usd_cap": CAP,
        "route": route(opts.port),
        "inputs": {
            f"{n}-{a}": digest(wire(v).decode()) for (n, a), v in prompts.items()
        },
        "drivers": {
            f: sha(HERE / f)
            for f in (
                "edit_context_choice.py",
                "first_test_choice.py",
                "idle_choice.py",
                "idle_input.py",
                "patch_context_replay.py",
                "meter.py",
                "tool_footprint.py",
            )
        },
    }, prompts


def main(opts):
    out = opts.out.resolve()
    plan, prompts = prepare(opts)
    if not opts.live:
        out.mkdir()
        save(out / "plan.json", plan)
        print(sha(out / "plan.json"))
        return
    assert sha(out / "plan.json") == opts.live and read(out / "plan.json") == plan
    assert set(out.iterdir()) == {out / "plan.json"}
    check_upstream(opts.port)
    runner.CAP, runner.OUTPUT = CAP, OUTPUT
    rows = []
    results = []
    for name, rep, arm in ORDER:
        dest = out / f"{name}-{rep}-{arm}"
        row = runner.issue(dest, out / "ledger.jsonl", opts.port, prompts[name, arm])
        rows.append(row)
        for key in ("id", "provider_request_id", "response_id"):
            assert len({r[key] for r in rows}) == len(rows)
        total = ledger_check(read_lines(out / "ledger.jsonl"), rows, CAP)
        calls = read(dest / "proposals.json")
        actions = [
            {"name": x["name"], "args": json.loads(x["arguments"])} for x in calls
        ]
        results.append(
            {
                "case": name,
                "rep": rep,
                "arm": arm,
                "status": row["status"],
                "actions": actions,
                "usage": row["usage"],
                "ms": row["ms"],
                "usd": row["estimated_usd"],
                "receipt": sha(dest / "meter.jsonl"),
            }
        )
        save(
            out / "report.json",
            {"plan": plan, "estimated_usd": total, "trials": results},
        )
        print(name, rep, arm, [a["name"] for a in actions], flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise ValueError("enable assertions")
    p = argparse.ArgumentParser(description=__doc__)
    for f in ("resume", "trial", "settings", "out"):
        p.add_argument(f, type=Path)
    p.add_argument("--live")
    p.add_argument("--port", type=int)
    os.umask(0o077)
    main(p.parse_args())
