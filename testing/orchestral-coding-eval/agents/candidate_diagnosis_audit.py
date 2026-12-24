"""Offline checks of surviving diagnosis submissions. No automatic task credit."""

import argparse
import hashlib
import tempfile
from pathlib import Path

from action_trace import load
from diagnosis_production import PROBES, production
from diagnosis_production_audit import inspect_suite, reconcile
from diagnosis_sensitivity import clean_root
from diagnosis_submitted import PACKAGE, compile_trial, variants
from diagnosis_timeline import TARGETS, trace
from exercise_receipts import delivered, read
from exercises import HERE, practice, save, sha, snapshot
from holdout_checks import overlay
from rust_checks import EXPECTED, Sandbox
from score import calls_in_order


def digest(code):
    return hashlib.sha256(code.encode()).hexdigest()


def phase_record(template, dest, phase, module, added, task, audit):
    ref = dest / (phase + ".json")
    if not audit:
        save(ref, compile_trial(template, module, dest, phase, added, task=task))
    data = read(ref)
    log = dest / (phase + ".log")
    err = dest / (phase + ".stderr")
    if (
        data["source"] != digest(module)
        or data["log"] != sha(log)
        or data["stderr"] != sha(err)
        or f"Compiling {PACKAGE} v" not in err.read_text()
    ):
        raise ValueError("replay provenance mismatch")
    if data["failed"] is None:
        if (
            data["exit"] != 101
            or "could not compile" not in err.read_text()
            or "test result:" in log.read_text()
        ):
            raise ValueError("ambiguous compile failure")
    else:
        inspect_suite(log.read_text(), EXPECTED | set(added), data)
    return data


def detection(records, added):
    if (
        records["submitted"]["failed"] != []
        or records["healthy"]["failed"] != []
        or records["faulty"]["failed"] is None
    ):
        return None
    return sorted(set(added).intersection(records["faulty"]["failed"]))


def review(root, registration, name, output, audit):
    plan = read(root / "live/plan.json")
    pin = read(registration)
    screen = read(root / "review/screen.json")
    order = [o for o in pin["design"]["order"] if o[0] == name]
    rows = [r for r in screen["rows"] if r["order"][0] == name]
    if (
        sha(registration) != screen["registration"]
        or sha(root / "live/plan.json") != screen["plan"]
        or plan["order"] != pin["design"]["order"]
        or [r["order"] for r in rows] != order
        or len(set(map(tuple, order))) != 15
        or practice.SUITE["revision"] != pin["tasks_revision"]
        or sha(HERE / "checks" / PROBES[name][1]) != pin["checks"][name]
        or any(sha(HERE / file) != value for file, value in pin["sources"].items())
    ):
        raise ValueError("different study, code, cases or missing receipts")
    task = practice.TASKS[name]
    path = task["edits"][0][0]
    if not audit:
        output.mkdir()
    result = []
    with tempfile.TemporaryDirectory() as tmp:
        template = Path(tmp).resolve() / "template"
        with clean_root(template) as workspace:
            practice.prepare(task, workspace)
            if not audit:
                box = Sandbox(workspace)
                for cmd in (["test", "--locked", "--no-run"], ["clean"]):
                    if box.run("cargo", *cmd, "--offline", "-p", PACKAGE)[0]:
                        raise ValueError("dependency preparation failed")
            workspace.rename(template)
        initial = snapshot(template)[0]
        faulty = (template / path).read_text()
        for row in rows:
            key = "-".join(map(str, row["order"]))
            trial = root / "live" / key
            turn = trial / "turn-1"
            check = root / "review" / key
            record = {k: row[k] for k in ("order", "result", "delivered", "tested")}
            result.append(record)
            if (
                row["result"] != sha(trial / "result.json")
                or initial != read(trial / "initial.json")
                or row["delivered"]
                != delivered(trial, task, read(trial / "result.json"))
            ):
                raise ValueError("trial changed")
            if row["tested"] is None:
                record["pending"] = True
                continue
            receipt = read(check / "receipt.json")
            reconcile(check, name, receipt)
            valid = all(
                receipt[phase]["exit"] == 0 for phase in ("original", "extended")
            )
            if (
                sha(check / "receipt.json") != row["receipt"]
                or sha(turn / "delta.json") != receipt["delta"]
                or valid is not row["tested"]
            ):
                raise ValueError("different production check")
            record["receipt"] = row["receipt"]
            if not (valid and row["delivered"]):
                continue
            meter = trial / "meter/turn-1.jsonl"
            record.update(meter=sha(meter), answer=sha(turn / "stdout.txt"))
            record["timeline"] = trace(
                load(trial, row["order"][-1], 1), calls_in_order(meter), TARGETS[name]
            )
            with tempfile.TemporaryDirectory() as buffer:
                source = Path(buffer).resolve()
                if set(overlay(source, turn)) != {path}:
                    raise ValueError("unexpected files")
                submitted = (source / path).read_text()
            original, changed = production(faulty, submitted)
            if (
                digest(original) != receipt["module"]
                or changed != receipt["test_module_changed"]
            ):
                raise ValueError("production bytes changed")
            modules, added = variants(faulty, submitted, task=task)
            dest = output / key
            if not audit:
                dest.mkdir()
            record["added"] = added
            phases = (
                ("submitted", "healthy", "faulty") if name == "D10" else ("submitted",)
            )
            record["suite"] = {
                phase: phase_record(
                    template, dest, phase, modules[phase], added, task, audit
                )
                for phase in phases
            }
            if name == "D10":
                record["detected_by_new_names"] = detection(record["suite"], added)
            print(key, [s["exit"] for s in record["suite"].values()], flush=True)
    return {
        "scope": "Supplemental submitted-suite checks on delivered production survivors only. No task credit. A missing direct command match needs review. Only D10 requires new tests.",
        "registration": sha(registration),
        "plan": screen["plan"],
        "sources": {
            f: sha(HERE / f)
            for f in (
                Path(__file__).name,
                "diagnosis_submitted.py",
                "diagnosis_production_audit.py",
                "diagnosis_timeline.py",
            )
        },
        "rows": result,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "output"):
        parser.add_argument(key, type=Path)
    parser.add_argument("name", choices=TARGETS)
    parser.add_argument("--audit", action="store_true")
    args = parser.parse_args()
    data = review(args.root, args.registration, args.name, args.output, args.audit)
    file = args.output / "report.json"
    if args.audit:
        if read(file) != data:
            raise ValueError("different audit")
    else:
        save(file, data)
