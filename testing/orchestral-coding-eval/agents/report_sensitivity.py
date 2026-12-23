"""D20 diagnostic. Check candidate tests independently against three isolated calculation errors."""

import argparse
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

from diagnosis_sensitivity import clean_root
from exercise_receipts import read
from exercises import HERE, practice, save, sha, snapshot
from extended_review import bound_checks, verify_turn
from multi_turn_checks import overlay, validate_paths, warm
from public_replay import schedule
from report_cases import reports
from rust_checks import EXPECTED, PACKAGE, Sandbox

FILTER = 'attempt.status == "passed" && !attempt.turns.is_empty()'
ORACLE = "independent_report_contract"
FAULTS = ("control", "timeout", "empty_turns", "maximum")
SWITCH = "EVAL_REPLAY_VARIANT"


def instrument(src):
    production, sep, tests = src.partition("#[cfg(test)]")
    if not sep or production.count(FILTER) != 1 or SWITCH in src:
        raise ValueError("ambiguous production selection")
    ranks = list(re.finditer(r"\b95\b", production))
    if (
        len(ranks) != 2
        or "elapsed.len() * 95"
        not in production.splitlines()[production.count("\n", 0, ranks[0].start())]
    ):
        raise ValueError("cannot distinguish existing percentile")
    selector = f'std::env::var("{SWITCH}").as_deref()'
    rank = ranks[1]
    production = (
        production[: rank.start()]
        + f'(if {selector} == Ok("maximum") {{ 100 }} else {{ 95 }})'
        + production[rank.end() :]
    )
    replacement = f"""match {selector} {{
        Ok("timeout") => ({FILTER}) || (attempt.status == "timeout" &&
            attempt.verification.as_ref().is_some_and(|v| v.passed) && !attempt.turns.is_empty()),
        Ok("empty_turns") => attempt.status == "passed",
        _ => {FILTER},
    }}"""
    return production.replace(FILTER, replacement) + sep + tests


def outcomes(text):
    rows = re.findall(r"(?m)^test ([a-zA-Z_][a-zA-Z0-9_:]*) \.\.\. (ok|FAILED)$", text)
    if not rows or len(rows) != len(dict(rows)):
        raise ValueError("missing or duplicate test")
    return dict(rows)


def verify_run(code, text, expected, fault):
    results = outcomes(text)
    if set(results) != expected or ORACLE not in expected:
        raise ValueError("test selection changed")
    failed = {name for name, status in results.items() if status == "FAILED"}
    if fault == "control":
        if code != 0 or failed:
            raise ValueError("unchanged behavior failed")
    else:
        if code != 101 or ORACLE not in failed or failed.intersection(EXPECTED):
            raise ValueError("mutation not isolated or invisible to independent probes")
        # Compilation failures, hangs and incidental panics cannot earn detection.
        for name in failed:
            section = text.split(f"---- {name} stdout ----\n")
            if len(section) != 2:
                raise ValueError("missing failure evidence")
            detail = section[1].split("\n---- ")[0].split("\nfailures:")[0]
            if "panicked at" not in detail or "assertion" not in detail:
                raise ValueError("non-assertion failure")
    return sorted(failed - {ORACLE})


def trial(template, initial, turn, i, receipt, prior, dest):
    validate_paths(read(turn / "delta.json"))
    checks = bound_checks(prior, receipt, "D20", sha(turn / "delta.json"))
    if not verify_turn("D20", i, checks, prior):
        raise ValueError("unverified source")
    before = outcomes((prior / "cargo.log").read_text())
    added = set(before) - EXPECTED - {ORACLE}
    selected = {k for k in before if k.startswith("report::tests::") or k == ORACLE}
    if (
        not added
        or not added.issubset(selected)
        or any(v != "ok" for v in before.values())
    ):
        raise ValueError("unexpected candidate suite")
    dest.mkdir()
    with clean_root(template) as root:
        if shutil.disk_usage(root.parent).free < 6 * 2**30:
            raise ValueError("not enough space")
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=90)
        if snapshot(root)[0] != initial:
            raise ValueError("modified workspace")
        overlay(root, turn)
        src = root / PACKAGE / "src"
        file = src / "report.rs"
        original = sha(file)
        file.write_text(instrument(file.read_text()))
        modified = sha(file)
        probe = (
            (HERE / "checks/report.rs")
            .read_text()
            .replace("__TEST_INPUT__", json.dumps(list(reports(i))))
        )
        with (src / "main.rs").open("a") as f:
            f.write("\n" + probe)
        sb = Sandbox(root)
        code, out, err = sb.run(
            "cargo",
            "test",
            "--offline",
            "--locked",
            "--no-run",
            "--message-format=json",
            "-p",
            PACKAGE.name,
        )
        (dest / "build.log").write_text(err)
        if code or f"Compiling {PACKAGE.name} v" not in err:
            raise ValueError("missing fresh build")
        (binary,) = [
            Path(r["executable"])
            for r in map(json.loads, out.splitlines())
            if r.get("executable") and r.get("profile", {}).get("test")
        ]
        if not binary.resolve().is_relative_to(root / "target/build"):
            raise ValueError("test binary outside sandbox")
        verdicts = {}
        for fault in FAULTS:
            sb.env[SWITCH] = fault
            status, stdout, stderr = sb.run(
                binary,
                "report::tests::",
                ORACLE,
                "--test-threads=1",
                "--color",
                "never",
                timeout=30,
            )
            (dest / (fault + ".log")).write_text(stdout + "\n" + stderr)
            verdicts[fault] = verify_run(status, stdout, selected, fault)
        return {
            "receipt": receipt,
            "original": original,
            "instrumented": modified,
            "extra_tests": sorted(added),
            "detected_by": verdicts,
            "logs": {p.name: sha(p) for p in sorted(dest.glob("*.log"))},
        }


def review(root, registration, continuation, observations, report, output):
    selected = schedule(root, registration, continuation, "D20")
    prior = read(report)
    index = {tuple(r["order"]): r for r in prior["attempts"]}
    if (
        len(index) != len(prior["attempts"])
        or prior["task"] != "D20"
        or set(index) != {tuple(entry) for entry, _, _ in selected}
        or prior["sources"]["observations"] != sha(observations / "observations.json")
    ):
        raise ValueError("different observations")
    output.mkdir()
    rows = []
    with tempfile.TemporaryDirectory(prefix="report-replay-") as tmp:
        template = Path(tmp).resolve() / "workspace"
        initial = warm(practice.TASKS["D20"], template)
        for entry, folder, result in selected:
            evidence = index[tuple(entry)]
            if (
                evidence["result"] != sha(folder / "result.json")
                or read(folder / "initial.json") != initial
                or len(result["turns"]) != 3
                or len(evidence["turns"]) != 3
            ):
                raise ValueError("unconfirmed submission")
            for i in (2, 3):
                key = f"{folder.name}-{i}"
                evidence_turn = trial(
                    template,
                    initial,
                    folder / f"turn-{i}",
                    i,
                    evidence["turns"][i - 1]["receipt"],
                    observations / key,
                    output / key,
                )
                rows.append({"order": entry, "turn": i, **evidence_turn})
                print(
                    key,
                    [k for k, v in evidence_turn["detected_by"].items() if v],
                    flush=True,
                )
    save(
        output / "report.json",
        {
            "scope": "D20 test sensitivity only. Successful patches with timeout included, passing attempts with no turns included, P95 replaced with maximum. No change to independent task criteria.",
            "driver": sha(Path(__file__)),
            "prior": sha(report),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for name in (
        "root",
        "registration",
        "continuation",
        "observations",
        "report",
        "output",
    ):
        cli.add_argument(name, type=Path)
    review(**vars(cli.parse_args()))
