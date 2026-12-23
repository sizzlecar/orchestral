"""Replay the submitted and original tests on offline D17/D18 snapshots."""

import argparse
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

from diagnosis_sensitivity import clean_root
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from long_checks import PROVIDER, allowed, warm_cli
from multi_turn_checks import warm
from public_replay import schedule
from rust_checks import PACKAGE, Sandbox


def targets(name, files):
    if name == "D17":
        return {"compare": ["-p", PACKAGE.name]}
    result = {"provider": ["-p", PROVIDER, "--test", "discovery"]}
    for path in files:
        match = re.fullmatch(r"apps/orchestral-cli/tests/([a-zA-Z0-9_]+)\.rs", path)
        if match:
            result["cli-" + match[1]] = ["-p", "orchestral-cli", "--test", match[1]]
    return result


def observe(sandbox, output, label, options):
    rc, out, err = sandbox.run(
        "cargo",
        "test",
        "--offline",
        "--locked",
        *options,
        "--",
        "--test-threads=1",
        timeout=540,
    )
    log = output / (label + ".log")
    log.write_text(out + "\n" + err)
    tests = re.findall(r"^test (\S+) \.\.\. ok$", out, re.MULTILINE)
    totals = re.findall(
        r"^test result: ok\. (\d+) passed; 0 failed; (\d+) ignored;", out, re.MULTILINE
    )
    return {
        "exit": rc,
        "log": sha(log),
        "passed_names": tests,
        "complete": bool(
            rc == 0
            and tests
            and totals
            and sum(int(r[0]) for r in totals) == len(tests)
            and not any(int(r[1]) for r in totals)
        ),
    }


def review(root, registration, continuation, output, name):
    attempts = schedule(root, registration, continuation, name)
    panel = {sha(a / "turn-1/delta.json"): a for _, a, _ in attempts}
    if len(panel) != 15:
        raise ValueError("ambiguous trial")
    output.mkdir()
    with tempfile.TemporaryDirectory(prefix="submitted-") as tmp:
        template = Path(tmp).resolve() / "workspace"
        initial = (
            warm_cli(template)
            if name == "D18"
            else warm(practice.TASKS[name], template)
        )
        for key, attempt in sorted(panel.items()):
            turn = attempt / "turn-1"
            changes = read(turn / "delta.json")
            if any(not allowed(name, k) for k in changes):
                raise ValueError("unreviewed scope")
            if shutil.disk_usage(output).free < 6 * 2**30:
                raise ValueError("insufficient space")
            with clean_root(template) as work:
                subprocess.run(
                    ["/bin/cp", "-pcR", template, work], check=True, timeout=90
                )
                if (
                    snapshot(work)[0] != initial
                    or read(attempt / "initial.json") != initial
                ):
                    raise ValueError("unexpected starting snapshot")
                overlay(work, turn)
                dest = output / key
                dest.mkdir()
                sandbox = Sandbox(work)
                checks = {
                    label: observe(sandbox, dest, label, opts)
                    for label, opts in targets(name, changes).items()
                }
                row = {
                    "delta": key,
                    "result": sha(attempt / "result.json"),
                    "tests": checks,
                    "driver": sha(Path(__file__)),
                }
                save(dest / "tests.json", row)
                print(
                    key[:10],
                    sum(r["complete"] for r in checks.values()),
                    len(checks),
                    flush=True,
                )
    save(
        output / "receipts.json",
        {key: sha(output / key / "tests.json") for key in panel},
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "registration", "continuation", "output"):
        cli.add_argument(arg, type=Path)
    cli.add_argument("name", choices=("D17", "D18"))
    review(**vars(cli.parse_args()))
