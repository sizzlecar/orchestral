"""Public D10. Do submitted tests accept the original missing_tests semantics?"""

import argparse
import os
import re
import tempfile
from pathlib import Path

import classifier_replay
from aggregation_probes import failures
from diagnosis_sensitivity import clean_root
from exercise_stage import match_registration
from exercises import practice, save, sha, snapshot
from patch_context_replay import digest, read
from rust_checks import PACKAGE
from session import regular_file
from verification_diagnostics import CHECK, DIGEST, FILE

SIGNATURE = "fn classify(process: ProcessResult, expected: &[String], stdout: &str) -> CheckResult {"
ORIGINAL = "zero_selected_tests_and_compile_errors_are_not_successful_checks"


def paired(text, computation):
    if text.count(SIGNATURE) != 1 or "fn submitted_classify" in text:
        raise ValueError("unrecognized classifier")
    production, marker, tests = text.partition("#[cfg(test)]")
    if not marker or "mod tests {" not in tests or "crate::verify" in text:
        raise ValueError("unsupported module layout")
    names = re.findall(r"#\[test\]\s+fn (\w+)\(", tests)
    if ORIGINAL not in names or len(set(names)) != text.count("#[test]"):
        raise ValueError("test count mismatch")
    wrapper = (
        SIGNATURE
        + "\n    let mut observed = submitted_classify(process, expected, stdout);\n"
        + computation
        + "    observed.missing_tests = missing_tests;\n    observed\n}\n"
    )
    restored = production.replace(
        SIGNATURE, SIGNATURE.replace("classify(", "submitted_classify(")
    )
    return restored + wrapper + marker + tests, names


def collect(root, registration, details, output):
    plan = read(root / "plan.json")
    source = read(details)
    order = [x for x in plan["order"] if x[0] == "D10"]
    if (
        match_registration(plan, registration) != source["registration"]
        or sha(CHECK) != DIGEST
        or source["check"] != DIGEST
        or [v["order"] for v in source["rows"]] != order
        or len(order) != 15
    ):
        raise ValueError("different rotation or verifier")
    output.mkdir()
    with tempfile.TemporaryDirectory(prefix="field-restore-") as tmp:
        work = Path(tmp).resolve() / "repo"
        task = practice.TASKS["D10"]
        practice.prepare(task, work)
        initial = snapshot(work)[0]
        ((path, old, new),) = task["edits"]
        seed = (work / FILE).read_text()
        if seed.count(new) != 1 or path != FILE.as_posix():
            raise ValueError("wrong starting code")
        clean = seed.replace(new, old)
        computation = clean[
            clean.index("    let missing_tests = expected") : clean.index(
                "    let failed_tests = expected"
            )
        ]
        rows = []
        # Build dependencies at the path that Cargo will see on each replay.
        # Move the stripped dependency tree outside the writable sandbox.
        with clean_root(work) as staging:
            practice.prepare(task, staging)
            classifier_replay.prepare_dependencies(staging, initial)
            (staging / "target").rename(work / "target")
        named = 0
        for n, row in enumerate(source["rows"]):
            folder = root / "-".join(map(str, row["order"]))
            turn = folder / "turn-1"
            if (
                read(folder / "initial.json") != initial
                or sha(turn / "delta.json") != row["delta"]
                or read(folder / "window.json")["order"] != row["order"]
            ):
                raise ValueError("unmatched submission")
            delta = read(turn / "delta.json")
            entry = {"order": row["order"], "delta": row["delta"]}
            rows.append(entry)
            if path not in delta:
                if row["modified_target"]:
                    raise ValueError("unexpected absence")
                continue
            text = regular_file(turn / "files" / FILE).decode()
            if digest(text) != delta[path]["sha256"] or not row["modified_target"]:
                raise ValueError("changed content")
            variant, tests = paired(text, computation)
            entry.update(tests=tests, source=digest(text), restored=digest(variant))
            check = "verify::independent_test_selection"
            names = {check, *(f"verify::tests::{t}" for t in tests)}
            entry["logs"] = {}
            results = {}
            for label, code in (("submitted", text), ("restored", variant)):
                log = output / f"{n}-{label}.log"
                with classifier_replay.isolated(work, initial) as sandbox:
                    (sandbox.root / FILE).write_text(code + "\n" + CHECK.read_text())
                    rc, out, err = sandbox.run(
                        "cargo",
                        "test",
                        "--offline",
                        "--locked",
                        "-p",
                        PACKAGE.name,
                        "--",
                        "--exact",
                        *sorted(names),
                        "--test-threads=1",
                        timeout=480,
                    )
                log.write_text(out + "\n" + err)
                if f"Compiling {PACKAGE.name} v" not in err:
                    raise ValueError("missing package rebuild")
                results[label] = failures(rc, out, names)
                entry["logs"][label] = sha(log)
                named += len(names)
            if (
                results["submitted"] != ([] if row["passed"] else [check])
                or check in results["restored"]
            ):
                raise ValueError(
                    "submitted baseline mismatch or field repair insufficient"
                )
            entry["independent_before"] = check not in results["submitted"]
            entry["independent_after"] = True
            entry["incompatible"] = [
                t for t in tests if f"verify::tests::{t}" in results["restored"]
            ]
            if ORIGINAL in entry["incompatible"]:
                raise ValueError("previous test rejects original field")
            print(
                entry["order"],
                entry["independent_before"],
                len(entry["incompatible"]),
                flush=True,
            )
        save(
            output / "report.json",
            {
                "scope": "Public D10, classifier only. Fresh workspaces, same tests. Only missing_tests replaced with frozen reference computation. Not a regrade.",
                "driver": sha(Path(__file__)),
                "details": sha(details),
                "check": DIGEST,
                "computation": digest(computation),
                "isolation": sha(Path(classifier_replay.__file__)),
                "named": named,
                "rows": rows,
            },
        )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "details", "output"):
        parser.add_argument(key, type=Path)
    collect(**vars(parser.parse_args()))
