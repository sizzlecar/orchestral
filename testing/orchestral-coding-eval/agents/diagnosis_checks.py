"""Independent behavior checks for single-module Rust development tasks."""

import argparse
import json
import os
import re
import tempfile
from pathlib import Path

import nested_cases
import reproduction_cases
from diagnosis_cases import DEVELOPMENT, cases
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from rust_checks import Sandbox

# Appended source file, test target, independent name and retained test names.
CHECKS = {
    **nested_cases.CHECKS,
    **reproduction_cases.CHECKS,
    "DS1": (
        "src/agent_protocol/context_usage.rs",
        ["--lib"],
        "agent_protocol::context_usage::independent_capacity_and_estimate",
        [
            "agent_protocol::context_usage::tests::context_reports_keep_estimates_and_unknown_limits_through_v1_telemetry",
            "agent_protocol::context_usage::tests::malformed_or_unrelated_reports_do_not_become_context_facts",
        ],
    ),
    "DS2": (
        "tests/restart.rs",
        ["--test", "restart"],
        "independent_chunk_boundaries",
        ["content_address_survives_restart_and_detects_tampering"],
    ),
    "DS3": (
        "src/responses/tests.rs",
        ["--lib"],
        "responses::tests::independent_provider_usage",
        [
            "responses::tests::json_terminal_mapping_foreign_replay_and_output_limits_are_enforced"
        ],
    ),
}


def verify(code, log, name, checks=CHECKS):
    _, _, check, original = checks[name]
    passed = re.findall(r"^test ([A-Za-z0-9_:]+) \.\.\. ok$", log, re.MULTILINE)
    missing = sorted(k for k in [*original, check] if passed.count(k) != 1)
    return {
        "exit": code,
        "missing": missing,
        "independent_red": (
            code == 101 and log.splitlines().count(f"test {check} ... FAILED") == 1
        ),
        "verified": (
            code == 0
            and not missing
            and len(passed) == len(original) + 1
            and log.count(f"test result: ok. {len(passed)} passed; 0 failed;") == 1
        ),
    }


def assess(
    task,
    output,
    *,
    attempt=None,
    reference=False,
    checks=CHECKS,
    development=DEVELOPMENT,
):
    name = task["id"]
    package = Path(*Path(task["edits"][0][0]).parts[:2])
    module, flags, check, original = checks[name]
    probe = development / f"{name}.rs"
    if attempt and reference:
        raise ValueError("cannot overlay candidate on reference")
    record = {"task": name, "probe": sha(probe), "driver": sha(Path(__file__))}
    with tempfile.TemporaryDirectory(prefix="diagnosis-") as tmp:
        root = Path(tmp).resolve() / "workspace"
        practice.prepare({**task, "edits": []} if reference else task, root)
        initial = snapshot(root)[0]
        if len(initial) != 530:
            raise ValueError("incorrect repository archive")
        if attempt:
            if initial != json.loads((attempt / "initial.json").read_text()):
                raise ValueError("initial workspace mismatch")
            turn = attempt / "turn-1"
            delta = turn / "delta.json"
            for path in json.loads(delta.read_text()):
                if not (
                    path.endswith(".md")
                    or (
                        Path(path).is_relative_to(package)
                        and Path(path).suffix == ".rs"
                        and Path(path).parts[2] in {"src", "tests"}
                    )
                ):
                    raise ValueError("out-of-scope edit requires separate review")
            overlay(root, turn)
            record["delta"] = sha(delta)
        with (root / package / module).open("a") as handle:
            handle.write("\n" + probe.read_text())
        output.mkdir()
        sandbox = Sandbox(root)
        code, out, err = sandbox.run(
            "cargo",
            "test",
            "--locked",
            "--offline",
            "-p",
            package.name,
            *flags,
            "--",
            "--exact",
            check,
            *original,
            timeout=360,
        )
        (output / "cargo.log").write_text(out + "\n" + err)
        record.update(verify(code, out, name, checks), log=sha(output / "cargo.log"))
        save(output / "checks.json", record)
        return record


def controls(target, name):
    task = {**cases(), **nested_cases.cases(), **reproduction_cases.cases()}[name]
    for kind in ("start", "reference"):
        out = target / f"{name}-{kind}"
        result = assess(task, out, reference=kind == "reference")
        print(kind, result, flush=True)
        if kind == "start" and name in (
            nested_cases.CHECKS | reproduction_cases.CHECKS
        ):
            original = CHECKS[name][3]
            log = (out / "cargo.log").read_text().splitlines()
            if not any(log.count(f"test {test} ... FAILED") == 1 for test in original):
                raise ValueError("original regression did not fail")
        if not result["independent_red" if kind == "start" else "verified"]:
            raise ValueError(f"invalid {kind} control")


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", type=Path)
    parser.add_argument("names", choices=list(CHECKS), nargs="+")
    opts = parser.parse_args()
    opts.target.mkdir(exist_ok=True)
    for key in opts.names:
        controls(opts.target, key)
