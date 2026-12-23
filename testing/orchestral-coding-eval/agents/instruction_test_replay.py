"""Run only newly declared offline CLI unit and nested tests missed by the primary D18 panel."""

import argparse
import os
import re
import shutil
import subprocess
import tempfile
from collections import defaultdict
from pathlib import Path

from diagnosis_sensitivity import clean_root
from exercise_receipts import read
from exercises import save, sha, snapshot
from extended_review import test_outcomes
from holdout_checks import overlay
from long_checks import allowed, warm_cli
from public_replay import schedule
from rust_checks import Sandbox

CLI = "apps/orchestral-cli/"
NESTED = "tests/agent_live_e2e/project_instructions.rs"
ATTR = re.compile(
    r"#\[(?:tokio::)?test(?:\([^\)]*\))?\]\s*(?:async\s+)?fn\s+(\w+)\s*\("
)
TARGETS = {"lib": ["--lib"], "nested": ["--test", "agent_live_e2e"]}


def additions(old, new):
    before, after = ATTR.findall(old), ATTR.findall(new)
    extra = [n for n in after if n not in before]
    if len(extra) != len(set(extra)):
        raise ValueError("duplicate new test name")
    return extra


def select(template, work, changes):
    groups = defaultdict(list)
    for path in sorted(changes):
        if not path.startswith(CLI) or not path.endswith(".rs"):
            continue
        local = path.removeprefix(CLI)
        if re.fullmatch(r"tests/\w+\.rs", local):
            continue  # Already covered by the archived top-level integration suite.
        if local != NESTED and not local.startswith("src/"):
            raise ValueError("unreviewed test location")
        source = template / path
        new = additions(
            source.read_text() if source.exists() else "", (work / path).read_text()
        )
        if new:
            groups["nested" if local == NESTED else "lib"].extend(new)
    return dict(groups)


def resolve(names, listing, target):
    candidates = re.findall(r"^([\w:]+): test$", listing, re.MULTILINE)
    result = []
    for name in names:
        found = [k for k in candidates if k.split("::")[-1] == name]
        if len(found) != 1 or (
            target == "nested" and found[0] != "project_instructions::" + name
        ):
            raise ValueError("new test missing, ambiguous or outside selected module")
        result.extend(found)
    if not result or len(result) != len(set(result)):
        raise ValueError("missing or repeated test")
    return sorted(result)


def complete(code, stdout, names):
    passed = re.findall(r"^test (\S+) \.\.\. ok$", stdout, re.MULTILINE)
    totals = re.findall(
        r"^test result: ok\. (\d+) passed; 0 failed; 0 ignored;", stdout, re.MULTILINE
    )
    return bool(
        names
        and code == 0
        and sorted(passed) == sorted(names)
        and totals == [str(len(names))]
    )


def run_tests(sandbox, dest, target, names):
    cmd = [
        "cargo",
        "test",
        "--offline",
        "--locked",
        "-p",
        "orchestral-cli",
        *TARGETS[target],
        "--",
    ]
    rc, text, err = sandbox.run(*cmd, "--list", timeout=540)
    listing = dest / (target + ".list")
    listing.write_text(text + "\n" + err)
    if rc or "Compiling orchestral-cli v" not in err and target == "lib":
        raise ValueError("failed to enumerate a fresh target")
    exact = resolve(names, text, target)
    code, out, err = sandbox.run(
        *cmd, "--test-threads=1", "--exact", *exact, timeout=540
    )
    log = dest / (target + ".log")
    log.write_text(out + "\n" + err)
    return {
        "names": exact,
        "listing": sha(listing),
        "log": sha(log),
        "exit": code,
        "complete": complete(code, out, exact),
    }


def replay(root, registration, continuation, primary, output):
    attempts = schedule(root, registration, continuation, "D18")
    panel = {sha(a / "turn-1/delta.json"): a for _, a, _ in attempts}
    receipts = read(primary / "receipts.json")
    if len(panel) != 15 or panel.keys() != receipts.keys():
        raise ValueError("different or incomplete panel")
    output.mkdir()
    rows = []
    with tempfile.TemporaryDirectory(prefix="instruction-tests-") as tmp:
        template = Path(tmp).resolve() / "workspace"
        initial = warm_cli(template)
        for key, attempt in sorted(panel.items()):
            test_outcomes(primary, key, attempt, "D18", receipts)
            turn = attempt / "turn-1"
            changes = read(turn / "delta.json")
            if not all(allowed("D18", k) for k in changes):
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
                    raise ValueError("changed starting point")
                overlay(work, turn)
                groups = select(template, work, changes)
                dest = output / key
                dest.mkdir()
                sandbox = Sandbox(work)
                checks = {k: run_tests(sandbox, dest, k, v) for k, v in groups.items()}
                row = {
                    "delta": key,
                    "result": sha(attempt / "result.json"),
                    "primary": receipts[key],
                    "targets": checks,
                }
                save(dest / "checks.json", row)
                rows.append({**row, "receipt": sha(dest / "checks.json")})
                print(
                    len(rows),
                    [(k, len(c["names"]), c["complete"]) for k, c in checks.items()],
                    flush=True,
                )
    save(
        output / "observations.json",
        {
            "scope": "Additional D18 CLI tests only. Empty targets mean no supplemental test was selected.",
            "registration": sha(registration),
            "continuation": sha(continuation),
            "driver": sha(Path(__file__)),
            "primary": sha(primary / "receipts.json"),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "continuation", "primary", "output"):
        cli.add_argument(name, type=Path)
    replay(**vars(cli.parse_args()))
