"""Public D10. Do submitted tests accept the original missing_tests semantics?"""

import argparse
import os
import re
import tempfile
from pathlib import Path

from aggregation_probes import failures
from exercise_stage import match_registration
from exercises import practice, save, sha, snapshot
from patch_context_replay import digest, read
from rust_checks import PACKAGE, Sandbox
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
        names = set()
        modules = []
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
            for label, code in (("submitted", text), ("restored", variant)):
                name = f"cross_{n}_{label}"
                (work / FILE.parent / f"{name}.rs").write_text(
                    code + "\n" + CHECK.read_text()
                )
                modules.append(f"#[cfg(test)] mod {name};")
                names.update(f"{name}::tests::{t}" for t in tests)
                names.add(f"{name}::independent_test_selection")
        with (work / FILE.parent / "main.rs").open("a") as f:
            f.write("\n" + "\n".join(modules) + "\n")
        sandbox = Sandbox(work)
        sandbox.env.update(
            CARGO_BUILD_JOBS="1", CARGO_PROFILE_TEST_DEBUG="0", CARGO_INCREMENTAL="0"
        )
        code, out, err = sandbox.run(
            "cargo",
            "test",
            "--offline",
            "--locked",
            "-p",
            PACKAGE.name,
            "--",
            "cross_",
            "--test-threads=1",
            timeout=480,
        )
        log = output / "run.log"
        log.write_text(out + "\n" + err)
        failed = failures(code, out, names)
        for n, (entry, row) in enumerate(zip(rows, source["rows"], strict=True)):
            if "tests" not in entry:
                continue
            old_name = f"cross_{n}_submitted::independent_test_selection"
            new_name = f"cross_{n}_restored::independent_test_selection"
            if (
                (old_name in failed) == row["passed"]
                or new_name in failed
                or any(t.startswith(f"cross_{n}_submitted::tests::") for t in failed)
            ):
                raise ValueError(
                    "submitted baseline mismatch or field repair insufficient"
                )
            entry["independent_before"] = old_name not in failed
            entry["independent_after"] = True
            entry["incompatible"] = [
                t for t in entry["tests"] if f"cross_{n}_restored::tests::{t}" in failed
            ]
            if ORIGINAL in entry["incompatible"]:
                raise ValueError("previous test rejects original field")
            print(
                entry["order"], entry["independent_before"], len(entry["incompatible"])
            )
        save(
            output / "report.json",
            {
                "scope": "Public D10, classifier only. Same tests in two modules. Only missing_tests replaced with frozen reference computation. Not a regrade.",
                "driver": sha(Path(__file__)),
                "details": sha(details),
                "check": DIGEST,
                "computation": digest(computation),
                "log": sha(log),
                "named": len(names),
                "rows": rows,
            },
        )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "details", "output"):
        parser.add_argument(key, type=Path)
    collect(**vars(parser.parse_args()))
