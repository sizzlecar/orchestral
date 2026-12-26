"""Audit one public D10 rotation with the original behavior and test-transfer checks."""

import argparse
import re
import tempfile
from pathlib import Path

from action_trace import load
from caller_comparison import timing
from candidate_diagnosis_audit import detection, digest, phase_record
from diagnosis_production import MARK, PROBES, production, run_once
from diagnosis_production_audit import reconcile
from diagnosis_sensitivity import clean_root
from diagnosis_submitted import PACKAGE, variants
from diagnosis_timeline import TARGETS, trace
from exercise_receipts import collect, read
from exercises import HERE, practice, save, sha, snapshot
from holdout_checks import overlay
from native_evidence import final_text
from response_rounds import matched
from rust_checks import Sandbox
from score import calls_in_order

REGISTRATION = "f4ae76f3e24da3132fb06ca38b33f2e4ed8cb5a9abca62133dfc3d3245d70114"
NAME = "D10"
TASK = practice.TASKS[NAME]
SOURCE = TASK["edits"][0][0]
PROBE = HERE / "checks" / PROBES[NAME][1]


def inputs(root):
    assert sha(root / "reg.json") == REGISTRATION
    reg = read(root / "reg.json")
    previous = HERE.parent / "reports/2026-12-26-d10-candidate.json"
    assert sha(previous) == reg["old"]
    assert reg["source"] == practice.SUITE["revision"] and sha(PROBE) == reg["probe"]
    assert all(sha(HERE / f) == h for f, h in reg["scripts"].items())
    for kind, control in reg["controls"].items():
        reconcile(root / kind, NAME, control)
    plan = read(root / "live/plan.json")
    meta = plan["campaign"]
    assert plan["order"] == reg["order"] and plan["limits"] == {NAME: reg["limits"]}
    assert (
        meta["client_cargo_sha256"]
        == read(previous)["plan"]["campaign"]["client_cargo_sha256"]
    )
    assert meta["seconds"] == reg["wall"] and meta["usd_cap"] == reg["cap"]
    assert meta["model"] == reg["model"] and meta["clients"] == reg["tools"]
    assert (
        meta["settings"] == {"32": reg["settings"]}
        and sha(root / "settings.json") == reg["settings"]
    )
    assert (
        meta["clients"]["orch"]["sha256"]
        == read(HERE.parent / "reports/2026-12-26-command-package.json")["results"][
            "candidate"
        ]["cli"]
    )
    return reg


def module_view(submitted):
    """Ignore a cfg attribute inside a complete one-line fixture string in tests.

    Used for boundary detection only. Never compile this view. The registered
    parser otherwise treats embedded Rust source as a second test module.
    """
    if submitted.count(MARK) != 1:
        raise ValueError("ambiguous module boundary")
    head, tests = submitted.split(MARK)
    tests = re.sub(
        r'(?m)^([ \t]*")#(?=\[cfg\(test\)\](?:[^"\\\n]|\\.)*",[ \t]*$)',
        r"\1",
        tests,
    )
    return head + MARK + tests


def check_production(folder, check, template, submitted, run):
    # Explicitly combine unchanged candidate production and unmodified original
    # tests. The temporary delta is a projection, not the submitted file.
    faulty = (template / SOURCE).read_text()
    body, changed = production(faulty, module_view(submitted))
    assert body == submitted.split(MARK)[0] + MARK + faulty.split(MARK)[1]
    with tempfile.TemporaryDirectory() as temp:
        attempt = Path(temp).resolve()
        turn = attempt / "turn-1"
        path = turn / "files" / SOURCE
        path.parent.mkdir(parents=True)
        path.write_text(body)
        save(attempt / "initial.json", read(folder / "initial.json"))
        save(turn / "delta.json", {SOURCE: {"sha256": sha(path), "mode": 0o600}})
        if run:
            run_once(TASK, check, PROBE, attempt=attempt)
        receipt = read(check / "receipt.json")
        reconcile(check, NAME, receipt)
        assert receipt["delta"] == sha(turn / "delta.json")
        assert receipt["module"] == digest(body) and not receipt["test_module_changed"]
    return {"production": receipt, "submitted_tests_changed": changed}


def analyze(root, template, row, run):
    client = row["client"]
    folder = root / "live" / f"{NAME}-1-{client}"
    turn = folder / "turn-1"
    check = root / "checks" / client
    meter = folder / "meter/turn-1.jsonl"
    assert snapshot(template)[0] == read(folder / "initial.json")
    delta = read(turn / "delta.json")
    answer = final_text(client, (turn / "stdout.txt").read_text())
    actions = load(folder, client, 1)
    calls = calls_in_order(meter)
    rounds = [
        {
            "phase": phase,
            "tools": [action.tool for action in batch],
            "upstream_ns": call["timing_ns"]["eof"] - call["timing_ns"]["upstream"],
        }
        for phase, call, batch in matched(calls, actions)
    ]
    result = {
        "response_digest": digest(answer),
        "meter": sha(meter),
        "delta": sha(turn / "delta.json"),
        "only_target": set(delta) == {SOURCE},
        "delivered": row["delivered_within_limits"],
        "rounds": rounds,
        "timing_ns": timing(meter, calls, row["ms"]),
    }
    if not result["only_target"]:
        return result
    result["timeline"] = trace(actions, calls, TARGETS[NAME])
    with tempfile.TemporaryDirectory() as temp:
        copy = Path(temp).resolve()
        assert set(overlay(copy, turn)) == {SOURCE}
        submitted = (copy / SOURCE).read_text()
    faulty = (template / SOURCE).read_text()
    result["embedded_attribute"] = module_view(submitted) != submitted
    result.update(check_production(folder, check, template, submitted, run))
    try:
        modules, added = variants(faulty, module_view(submitted), task=TASK)
    except ValueError as exc:
        if str(exc) != "missing or duplicate original test":
            raise
        return {**result, "transfer_invalid": str(exc)}
    modules = {
        k: v.split(MARK)[0] + MARK + submitted.split(MARK)[1]
        for k, v in modules.items()
    }
    assert modules["submitted"] == submitted
    tests = check / "tests"
    if run:
        tests.mkdir()
    records = {
        k: phase_record(template, tests, k, body, added, TASK, not run)
        for k, body in modules.items()
    }
    return {
        **result,
        "test_phases": records,
        "added": added,
        "detected_by_added": detection(records, added),
    }


def review(root, run):
    reg = inputs(root)
    invoice = collect(root / "live")
    if invoice["recorded"]:
        assert invoice["contract"]["reasoning"] == reg["effort"]
    if run:
        (root / "checks").mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        template = Path(tmp).resolve() / "template"
        with clean_root(template) as work:
            practice.prepare(TASK, work)
            if run:
                sandbox = Sandbox(work)
                for cmd in (["test", "--locked", "--no-run"], ["clean"]):
                    assert (
                        sandbox.run("cargo", *cmd, "--offline", "-p", PACKAGE)[0] == 0
                    )
            work.rename(template)
        results = {}
        for row in invoice["attempts"]:
            client = row["client"]
            dest = root / "checks" / client
            assert not dest.exists() or (dest / "receipt.json").is_file()
            item = analyze(root, template, row, run and not dest.exists())
            results[client] = item
            print(
                client,
                row["ms"],
                item.get("timeline"),
                item.get("detected_by_added"),
                flush=True,
            )
    return {
        "scope": "Single public development exercise. No grade for missing receipts. Verify answer accuracy and scope separately.",
        "registration": REGISTRATION,
        "plan": reg,
        "invoice": invoice,
        "ledger": sha(root / "live/ledger.jsonl"),
        "checks": results,
        "audit": sha(Path(__file__)),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--run", action="store_true")
    args = p.parse_args()
    save(args.output, review(args.root.resolve(), args.run))
