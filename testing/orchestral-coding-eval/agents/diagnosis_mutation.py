"""Reintroduce D10's observable defect without dropping fields added by a submission."""

import argparse
import hashlib
import os
import re
import subprocess
import tempfile
from pathlib import Path

from d_packets import bound_rows
from diagnosis_production import MARK, OTHERS
from diagnosis_sensitivity import clean_root, outcomes
from diagnosis_submitted import PACKAGE, SOURCE, TASK, variants
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from public_replay import schedule
from rust_checks import Sandbox

HEADER = "fn classify(process: ProcessResult, expected: &[String], stdout: &str) -> CheckResult {"
DELEGATE = "submitted_classification_for_control"
WRAPPER = """
    let mut observed = submitted_classification_for_control(process, expected, stdout);
    if observed.process.success() {
        observed.missing_tests.clear();
    }
    observed
}

"""


def mutate(source):
    head, tests = source.split(MARK)
    if head.count(HEADER) != 1 or DELEGATE in source:
        raise ValueError("ambiguous classifier")
    before, body = head.split(HEADER)
    return (
        before
        + HEADER
        + WRAPPER
        + HEADER.replace("classify", DELEGATE)
        + body
        + MARK
        + tests
    )


def failed_assertions(status, text, names):
    failed = outcomes(status, text, names)
    for name in failed:
        if not re.search(
            rf"(?m)^thread '{re.escape(name)}'(?: \(\d+\))? panicked at [^\n]+:\nassertion ",
            text,
        ):
            raise ValueError("not an assertion failure")
    return failed


def run(template, source, names, dest):
    with clean_root(template) as root:
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True)
        (root / SOURCE).write_text(source)
        before = snapshot(root)[0]
        status, text, err = Sandbox(root).run(
            "cargo",
            "test",
            "--offline",
            "--locked",
            "-p",
            PACKAGE,
            "--",
            "--exact",
            *names,
        )
        dest.mkdir()
        (dest / "cargo.log").write_text(text)
        (dest / "cargo.stderr").write_text(err)
        if snapshot(root)[0] != before or f"Compiling {PACKAGE} v" not in err:
            raise ValueError("unconfirmed isolated rebuild")
        save(
            dest / "result.json",
            {
                "source": sha(root / SOURCE),
                "exit": status,
                "log": sha(dest / "cargo.log"),
                "stderr": sha(dest / "cargo.stderr"),
            },
        )


def replay(study, registration, continuation, collection, output, audit=False):
    index = bound_rows(collection, registration, continuation)
    trials = schedule(study, registration, continuation, "D10")
    if not audit:
        output.mkdir()
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        template = Path(tmp).resolve() / "template"
        with clean_root(template) as work:
            practice.prepare(TASK, work)
            if not audit:
                box = Sandbox(work)
                for cmd in (["test", "--locked", "--no-run"], ["clean"]):
                    if box.run("cargo", *cmd, "--offline", "-p", PACKAGE)[0]:
                        raise ValueError("cannot prepare dependencies")
            work.rename(template)
        initial = snapshot(template)[0]
        for order, folder, _ in trials:
            ref = index.pop(tuple(order))
            if ref["result"] != sha(folder / "result.json") or initial != read(
                folder / "initial.json"
            ):
                raise ValueError("unbound trial")
            turn = folder / "turn-1"
            with tempfile.TemporaryDirectory() as buf:
                checked = Path(buf).resolve()
                changed = set(overlay(checked, turn))
                if changed in OTHERS["D10"]:
                    continue
                if changed != {SOURCE}:
                    raise ValueError("unknown scope")
                submitted = (checked / SOURCE).read_text()
            _, names = variants((template / SOURCE).read_text(), submitted)
            if not names:
                raise ValueError("no new test to select")
            dest = output / folder.name
            source = mutate(submitted)
            if not audit:
                run(template, source, names, dest)
            record = read(dest / "result.json")
            if (
                record["log"] != sha(dest / "cargo.log")
                or record["stderr"] != sha(dest / "cargo.stderr")
                or f"Compiling {PACKAGE} v" not in (dest / "cargo.stderr").read_text()
                or record["source"] != hashlib.sha256(source.encode()).hexdigest()
            ):
                raise ValueError("unconfirmed control")
            failed = failed_assertions(
                record["exit"], (dest / "cargo.log").read_text(), names
            )
            rows.append(
                {
                    "order": order,
                    "result": ref["result"],
                    "delta": sha(turn / "delta.json"),
                    "submitted": hashlib.sha256(submitted.encode()).hexdigest(),
                    "names": names,
                    "failed": failed,
                    **record,
                }
            )
            print(folder.name, len(names), len(failed), flush=True)
    if len(rows) != 14:
        raise ValueError("incomplete panel")
    report = {
        "collection": sha(collection),
        "driver": sha(Path(__file__)),
        "scope": "Supplemental only. On process success, clear missing tests in the submitted classifier. Require separate unmodified suite evidence. Does not replace pinned behavior or test portability checks.",
        "rows": rows,
    }
    if audit:
        if read(output / "report.json") != report:
            raise ValueError("inconsistent replay")
    else:
        save(output / "report.json", report)


if __name__ == "__main__":
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("study", "registration", "continuation", "collection", "output"):
        p.add_argument(key, type=Path)
    p.add_argument("--audit", action="store_true")
    replay(**vars(p.parse_args()))
