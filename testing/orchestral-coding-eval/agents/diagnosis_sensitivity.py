"""Check submitted Rust regressions against the pinned good and faulty implementations."""

import argparse
import hashlib
import os
import re
import shutil
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path

import nested_cases
import reproduction_cases
from diagnosis_cases import cases
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from rust_checks import Sandbox

# The retained round-trip assertion fails before reaching extra assertions.
# Isolate only the newly submitted checks in *both* sensitivity runs.
# Independent behavior checks always run on the untouched submissions.
ROUND_TRIP = re.compile(
    r"assert_eq!\(\s*ContextUsageReport::from_telemetry\(&decoded\),\s*"
    r"Some\(report(?:\.clone\(\))?\)\s*\);"
)
TEST = re.compile(r"(?m)^\s*#\[(?:tokio::)?test\]\s*(?:async )?fn (\w+)\(")


class NeedsReview(ValueError):
    """No unambiguous test-only overlay. Leave sensitivity unscored."""


def transfer_tasks(plan):
    # Reproduction uses a library case as its original. Run the same independent
    # behavioral and red/green checks on it, separately labelled in the plan.
    if plan["panel"] == "reproduction":
        contract = reproduction_cases.contract()
        tasks = reproduction_cases.cases()
        if (
            any(plan.get(k) != v for k, v in contract.items())
            or plan["cases"] != tasks
            or list(tasks) != [*plan["original"], *plan["transfer"]]
        ):
            raise ValueError("changed reproduction checks")
        return tasks
    if plan["panel"] == "nested":
        contract = nested_cases.contract()
        tasks = nested_cases.cases()
        if (
            plan["checks"] != contract["checks"]
            or plan["retained_tests"] != contract["retained_tests"]
        ):
            raise ValueError("changed transfer checks")
    elif plan["panel"] == "diagnosis":
        tasks = cases()
    else:
        raise ValueError("unexpected study")
    names = [key for key in tasks if key != "D09"]
    if names != plan["transfer"] or tasks != plan["cases"]:
        raise ValueError("changed transfer tasks")
    return {name: tasks[name] for name in names}


def isolate_nested(task, template, root, turn, implementation):
    file = Path(task["edits"][0][0])
    marker = "#[cfg(test)]\nmod tests"
    if implementation.count(marker) != 1:
        raise ValueError("unexpected fixture")
    production, layout = implementation.split(marker)
    external = layout.strip() == ";"
    module = file.with_suffix("") / "tests.rs" if external else file
    changes = read(turn / "delta.json")
    if not isinstance(changes, dict):
        raise TypeError("invalid file inventory")
    if set(changes) != {str(file), str(module)} or None in changes.values():
        raise NeedsReview("unexpected patch layout")
    overlay(root, turn)
    submitted = (root / file).read_text()
    if submitted.count(marker) != 1:
        raise NeedsReview("ambiguous test boundary")
    _, body = submitted.split(marker)
    if external:
        if body != layout:
            raise NeedsReview("changed module declaration")
        (root / file).write_text(implementation)
        before = (template / module).read_text()
        tests = (root / module).read_text()
    else:
        if not body.strip().startswith("{") or not body.strip().endswith("}"):
            raise NeedsReview("unrecognized inline tests")
        before, tests = layout, body
        (root / file).write_text(production + marker + body)
    # Retain every nonblank old line in sequence, including all old assertions.
    # The test runner selects only new names. A red original test must never
    # be enough to demonstrate detection.
    remaining = iter(tests.splitlines())
    if not all(line in remaining for line in before.splitlines() if line.strip()):
        raise NeedsReview("existing test code changed")
    names = TEST.findall(tests)
    added = set(names) - set(TEST.findall(before))
    if not added or len(set(names)) != len(names):
        raise NeedsReview("no unambiguous new named tests")
    prefix = (nested_cases.CHECKS | reproduction_cases.CHECKS)[task["id"]][2].rsplit(
        "::", 1
    )[0]
    return (
        ["--lib"],
        sorted(f"{prefix}::tests::{n}" for n in added),
        hashlib.sha256(tests.encode()).hexdigest(),
    )


def isolate(task, template, root, turn, healthy):
    name = task["id"]
    (edit,) = task["edits"]
    file, fixed, defect = edit
    original = (template / file).read_text()
    if original.count(defect) != 1:
        raise ValueError("ambiguous source change")
    implementation = original.replace(defect, fixed) if healthy else original
    if name in (nested_cases.CHECKS | reproduction_cases.CHECKS):
        return isolate_nested(task, template, root, turn, implementation)
    package = Path(*Path(file).parts[:2])
    delta = read(turn / "delta.json")
    if file not in delta:
        raise ValueError("missing production change")
    if name == "DS1":
        module = file
    else:
        (module,) = set(delta) - {file}
        path = Path(module)
        if name == "DS2":
            if path.parent != package / "tests" or not re.fullmatch(
                r"\w+\.rs", path.name
            ):
                raise ValueError("unexpected integration test")
        elif name != "DS3" or path != package / "src/responses/tests.rs":
            raise ValueError("unexpected module")
    if set(delta) != {file, module}:
        raise ValueError("unexpected file in submission")
    overlay(root, turn)
    previous = (template / module).read_text() if (template / module).exists() else ""
    tests = (root / module).read_text()
    if name == "DS1":
        marker = "#[cfg(test)]\nmod tests {"
        head, _ = implementation.split(marker)
        _, body = tests.split(marker)
        isolated, count = ROUND_TRIP.subn("let _ = (&decoded, &report);", body)
        if count != 1 or len(ROUND_TRIP.findall(original)) != 1:
            raise ValueError("cannot identify pre-existing assertion")
        tests = implementation = head + marker + isolated
    (root / file).write_text(implementation)
    names = TEST.findall(tests)
    if set(TEST.findall(previous)) - set(names) or len(names) != len(set(names)):
        raise ValueError("changed test inventory")
    if name == "DS2":
        flags = ["--test", Path(module).stem]
        prefix = ""
    else:
        flags = ["--lib"]
        prefix = (
            "responses::tests::"
            if name == "DS3"
            else "agent_protocol::context_usage::tests::"
        )
    if name == "DS3":
        names = sorted(set(names) - set(TEST.findall(previous)))
    if not names:
        raise ValueError("missing submitted checks")
    return flags, sorted(prefix + n for n in names), sha(root / module)


def outcomes(code, stdout, names):
    matches = re.findall(r"^test ([\w:]+) \.\.\. (ok|FAILED)$", stdout, re.MULTILINE)
    if sorted(k for k, _ in matches) != names:
        raise ValueError("missing or duplicated tests")
    failed = sorted(k for k, v in matches if v == "FAILED")
    status = "FAILED" if failed else "ok"
    summary = f"test result: {status}. {len(names) - len(failed)} passed; {len(failed)} failed; 0 ignored;"
    if stdout.count(summary) != 1 or code != (101 if failed else 0):
        raise ValueError("unconfirmed test verdict")
    return failed


@contextmanager
def clean_root(template):
    # Cargo records absolute dependency paths. Recreate the same path from
    # scratch each time, with the template outside the sandbox's writable tree.
    work = template.parent / "isolated"
    work.mkdir()
    try:
        yield work / "workspace"
    finally:
        shutil.rmtree(work)


def replay(template, task, attempt, output, healthy):
    condition = "reference" if healthy else "fault"
    with clean_root(template) as root:
        # Copy-on-write only from the pristine tree. Never share writes or
        # compiled submissions across cases, clients or conditions.
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=90)
        if snapshot(root)[0] != read(attempt / "initial.json"):
            raise ValueError("unexpected initial state")
        flags, names, source = isolate(
            task, template, root, attempt / "turn-1", healthy
        )
        package = Path(task["edits"][0][0]).parts[1]
        code, out, err = Sandbox(root).run(
            "cargo",
            "test",
            "--offline",
            "--locked",
            "-p",
            package,
            *flags,
            "--",
            "--exact",
            *names,
            timeout=360,
        )
        log = output / f"{condition}.log"
        log.write_text(out + "\n" + err)
        if f"Compiling {package} v" not in err:
            raise ValueError("did not rebuild the tested package")
        return {
            "module": source,
            "names": names,
            "exit": code,
            "failed": outcomes(code, out, names),
            "log": sha(log),
        }


def prepare(task, template):
    practice.prepare(task, template)
    package = Path(task["edits"][0][0]).parts[1]
    flags = ["--test", "restart"] if task["id"] == "DS2" else ["--lib"]
    sandbox = Sandbox(template)
    for command in [
        ["test", "--locked", "--no-run", *flags],
        ["clean"],
    ]:
        code, _, _ = sandbox.run(
            "cargo", *command, "--offline", "-p", package, timeout=360
        )
        if code:
            raise ValueError("failed to prepare clean dependencies")


def review(root, registration, receipts, output):
    plan = read(root / "plan.json")
    invoice = read(receipts)
    if (
        read(registration)
        != {k: v for k, v in plan.items() if k not in ("config", "started")}
        or plan["source"] != practice.SUITE["revision"]
        or invoice["plan_digest"] != sha(root / "plan.json")
        or invoice["missing"]
        or invoice["recorded"] != 80
    ):
        raise ValueError("unconfirmed study")
    attempts = {}
    for entry, row in zip(plan["order"], invoice["attempts"], strict=True):
        if entry != [row["task"], row["repetition"], row["arm"]]:
            raise ValueError("inconsistent order")
        path = root / "-".join(map(str, entry))
        if sha(path / "result.json") != row["result_digest"] or path in attempts:
            raise ValueError("changed or repeated submission")
        attempts[path] = row
    output.mkdir()
    for name, task in transfer_tasks(plan).items():
        with tempfile.TemporaryDirectory(prefix="sensitivity-base-") as tmp:
            template = Path(tmp).resolve() / "workspace"
            with clean_root(template) as workspace:
                prepare(task, workspace)
                workspace.rename(template)
            for attempt, row in attempts.items():
                if row["task"] != name:
                    continue
                if shutil.disk_usage(output).free < 6 * 2**30:
                    raise ValueError("insufficient free space")
                dest = output / attempt.name
                dest.mkdir()
                record = {
                    "registration": sha(registration),
                    "driver": sha(Path(__file__)),
                    "result": row["result_digest"],
                    "delta": sha(attempt / "turn-1/delta.json"),
                    "isolated_round_trip": name == "DS1",
                }
                try:
                    ref, bad = [
                        replay(template, task, attempt, dest, healthy)
                        for healthy in (True, False)
                    ]
                except NeedsReview as exc:
                    record.update(detected=None, pending=str(exc))
                else:
                    if ref["names"] != bad["names"] or (
                        name != "DS1" and ref["module"] != bad["module"]
                    ):
                        raise ValueError("test selection changed")
                    record.update(
                        reference=ref,
                        fault=bad,
                        detected=not ref["failed"] and bool(bad["failed"]),
                    )
                save(dest / "checks.json", record)
                print(attempt.name, record["detected"], flush=True)


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("root", "registration", "receipts", "output"):
        parser.add_argument(field, type=Path)
    review(**vars(parser.parse_args()))
