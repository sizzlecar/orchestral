"""Replay the submitted D10 tests on submitted, pinned good and pinned faulty code."""

import argparse
import hashlib
import os
import subprocess
import tempfile
from pathlib import Path

from d_packets import bound_rows
from diagnosis_production import MARK, OTHERS, production
from diagnosis_production_audit import inspect_suite
from diagnosis_sensitivity import TEST, clean_root, outcomes
from diagnosis_timeline import TARGETS
from exercise_receipts import delivered, read
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from public_replay import schedule
from rust_checks import EXPECTED, Sandbox

TASK = practice.TASKS["D10"]
SOURCE, GOOD, DEFECT = TASK["edits"][0]
PACKAGE = "orchestral-coding-eval"


def variants(faulty, submitted, *, task=TASK):
    # Verify both module boundaries, then keep the entire submitted test body
    # identical in all three runs. A failing pre-existing test earns no credit.
    production(faulty, submitted)
    head, _ = faulty.split(MARK)
    _, tests = submitted.split(MARK)
    ((_, good, defect),) = task["edits"]
    if head.count(defect) != 1:
        raise ValueError("ambiguous mutation")
    prefix = TARGETS[task["id"]].rsplit("::", 1)[0] + "::"
    names = [prefix + n for n in TEST.findall(tests)]
    required = {n for n in EXPECTED if n.startswith(prefix)}
    if not required or not required.issubset(names) or len(set(names)) != len(names):
        raise ValueError("missing or duplicate original test")
    return {
        "submitted": submitted,
        "healthy": head.replace(defect, good) + MARK + tests,
        "faulty": head + MARK + tests,
    }, sorted(set(names) - EXPECTED)


def compile_trial(template, source, dest, phase, added, *, task=TASK):
    with clean_root(template) as root:
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True)
        path = root / task["edits"][0][0]
        path.write_text(source)
        before = snapshot(root)[0]
        code, out, err = Sandbox(root).run(
            "cargo", "test", "--offline", "--locked", "-p", PACKAGE
        )
        log, stderr = dest / (phase + ".log"), dest / (phase + ".stderr")
        log.write_text(out)
        stderr.write_text(err)
        if before != snapshot(root)[0] or f"Compiling {PACKAGE} v" not in err:
            raise ValueError("unconfirmed rebuild or modified workspace")
        record = {
            "source": sha(path),
            "exit": code,
            "log": sha(log),
            "stderr": sha(stderr),
        }
        if code == 101 and "could not compile" in err and "test result:" not in out:
            return {**record, "failed": None}
        expected = EXPECTED | set(added)
        record["failed"] = outcomes(code, out, sorted(expected))
        inspect_suite(out, expected, record)
        return record


def evidence(
    study, registration, continuation, collection, previous, output, audit=False
):
    prior = read(previous)
    catalog = bound_rows(collection, registration, continuation)
    trials = schedule(study, registration, continuation, "D10")
    index = {tuple(r["order"]): r for r in prior["rows"] if r["order"][0] == "D10"}
    if prior["collection"] != sha(collection) or len(index) != 15 or len(trials) != 15:
        raise ValueError("unbound production results")
    if not audit:
        output.mkdir()
    rows = []
    with tempfile.TemporaryDirectory(prefix="submitted-diagnosis-") as tmp:
        template = Path(tmp).resolve() / "template"
        with clean_root(template) as root:
            practice.prepare(TASK, root)
            if not audit:
                box = Sandbox(root)
                for cmd in (["test", "--locked", "--no-run"], ["clean"]):
                    code, _, _ = box.run("cargo", *cmd, "--offline", "-p", PACKAGE)
                    if code:
                        raise ValueError("cannot prepare isolated dependencies")
            root.rename(template)
        initial = snapshot(template)[0]
        faulty = (template / SOURCE).read_text()
        for order, folder, result in trials:
            prior_row = index.pop(tuple(order))
            ref = catalog[tuple(order)]
            turn = folder / "turn-1"
            if (
                len(initial) != 530
                or read(folder / "initial.json") != initial
                or sha(folder / "window.json") != ref["window"]
                or not sha(folder / "result.json")
                == ref["result"]
                == prior_row["result"]
                or not delivered(folder, TASK, result)
                == ref["delivered"]
                == prior_row["delivered"]
                or sha(turn / "delta.json") != prior_row["delta"]
            ):
                raise ValueError("mismatched original trial")
            row = {
                "order": order,
                "result": ref["result"],
                "delta": prior_row["delta"],
                "delivered": ref["delivered"],
            }
            rows.append(row)
            with tempfile.TemporaryDirectory() as buffer:
                changes = set(overlay(Path(buffer).resolve(), turn))
                if changes != {SOURCE}:
                    if changes not in OTHERS["D10"] or not prior_row["outside_package"]:
                        raise ValueError("unexpected change set")
                    row["outside_package"] = True
                    continue
                submitted = (Path(buffer) / SOURCE).read_text()
            original, changed = production(faulty, submitted)
            if (
                hashlib.sha256(original.encode()).hexdigest() != prior_row["module"]
                or prior_row["outside_package"]
                or changed != prior_row["test_module_changed"]
            ):
                raise ValueError("production digest mismatch")
            modules, added = variants(faulty, submitted)
            row["added"] = added
            dest = output / folder.name
            if not audit:
                dest.mkdir()
            for phase, code in modules.items():
                if audit:
                    record = read(dest / (phase + ".json"))
                    log, err = dest / (phase + ".log"), dest / (phase + ".stderr")
                    if (
                        record["log"] != sha(log)
                        or record["stderr"] != sha(err)
                        or record["source"] != hashlib.sha256(code.encode()).hexdigest()
                        or f"Compiling {PACKAGE} v" not in err.read_text()
                    ):
                        raise ValueError("replay provenance mismatch")
                    if record["failed"] is None:
                        if (
                            record["exit"] != 101
                            or "could not compile" not in err.read_text()
                            or "test result:" in log.read_text()
                        ):
                            raise ValueError("ambiguous compilation failure")
                    else:
                        inspect_suite(log.read_text(), EXPECTED | set(added), record)
                else:
                    record = compile_trial(template, code, dest, phase, added)
                    save(dest / (phase + ".json"), record)
                row[phase] = record
            row["detected_by_new_names"] = (
                sorted(set(row["faulty"]["failed"]) & set(added))
                if row["healthy"]["failed"] == []
                and row["faulty"]["failed"] is not None
                else None
            )
            print(folder.name, [row[k]["exit"] for k in modules], flush=True)
    return {
        "scope": "D10 submitted test modules on all three implementations. Only new named failures count as detection when the complete healthy suite passes. No credit for the retained failure, uncompiled tests or other task criteria.",
        "driver": sha(Path(__file__)),
        "collection": sha(collection),
        "prior": sha(previous),
        "rows": rows,
    }


if __name__ == "__main__":
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    for key in (
        "study",
        "registration",
        "continuation",
        "collection",
        "previous",
        "output",
    ):
        p.add_argument(key, type=Path)
    p.add_argument("--audit", action="store_true")
    a = p.parse_args()
    report = evidence(**vars(a))
    file = a.output / "report.json"
    if a.audit:
        if read(file) != report:
            raise ValueError("replay report mismatch")
    else:
        save(file, report)
