"""Offline positive and negative controls for two public release traces."""

import argparse
import json
import os
import re
import subprocess
from pathlib import Path

from exercises import HERE, save, sha

BASE = "3cef7ef8abb644cb7ff9a8eaaaf7f14a0569a907"
FS = "orchestral-project-instructions-fs"
CLI = "project_instructions::cli_reports_oversized_instructions_before_dispatching_a_model"
CARGO = HERE / "cargo-config.toml"
CATALOG = HERE.parent / "tasks.json"
PROBE = HERE.parent / "checks/instructions.rs"
CHECKS = {
    "single_document": [
        "-p",
        "orchestral-cli",
        "--test",
        "agent_live_e2e",
        CLI,
        "--",
        "--exact",
    ],
    "discovery": ["-p", FS, "--test", "discovery"],
    "contract": ["-p", FS, "--test", "coding_eval_contract", "--", "--test-threads=1"],
}
CROSS = "instruction-budget-contract"
EMPTY = "instructions-empty-override"


def run(root, log, args):
    cmd = ["cargo", "--config", str(CARGO), "test", "--offline", "--locked", *args]
    result = subprocess.run(
        cmd,
        cwd=root,
        capture_output=True,
        timeout=360,
        check=False,
        # A reused target tree can make a git archive with old mtimes look fresh.
        env={**os.environ, "CARGO_TARGET_DIR": str(root / "target")},
    )
    log.with_suffix(".out").write_bytes(result.stdout)
    log.with_suffix(".err").write_bytes(result.stderr)
    rows = re.findall(
        r"^test (\S+) \.\.\. (ok|FAILED)$", result.stdout.decode(), re.MULTILINE
    )
    if not rows or len(dict(rows)) != len(rows):
        raise ValueError("missing test evidence")
    passed = sum(v == "ok" for _, v in rows)
    failed = len(rows) - passed
    expected = f"{passed} passed; {failed} failed; 0 ignored; 0 measured;"
    if (
        result.stdout.count(b"test result:") != 1
        or expected.encode() not in result.stdout
    ):
        raise ValueError("unexpected summary")
    if result.returncode != (101 if failed else 0):
        raise ValueError("inconsistent exit code")
    return dict(sorted(rows))


def main(work):
    work.mkdir()
    root = work / "source"
    root.mkdir()
    archive = work / "source.tar"
    subprocess.run(
        ["git", "archive", "-o", archive, BASE], cwd=HERE.parents[2], check=True
    )
    subprocess.run(["tar", "-xf", archive], cwd=root, check=True)
    (root / f"plugins/{FS}/tests/coding_eval_contract.rs").write_bytes(
        PROBE.read_bytes()
    )
    tasks = {t["id"]: t for t in json.loads(CATALOG.read_text())["tasks"]}
    mutations = tasks[CROSS]["mutations"] + tasks[EMPTY]["mutations"]
    original = {m["path"]: (root / m["path"]).read_text() for m in mutations}
    rows = {}
    report = {
        "scope": "Public frozen sources. Native offline tests on reference and seeded faults, not on submitted edits. No live model, client score, timing or claims about unexecuted tests.",
        "base": BASE,
        "driver": sha(Path(__file__)),
        "config": sha(CARGO),
        "catalog": sha(CATALOG),
        "probe": sha(PROBE),
        "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
        "checks": CHECKS,
        "results": rows,
    }
    for name, subset in [
        ("reference", []),
        ("empty", [2]),
        ("aggregate", [1]),
        ("zero", [0]),
        ("both", [0, 1]),
    ]:
        files = original.copy()
        for i in subset:
            m = mutations[i]
            path = m["path"]
            if files[path].count(m["before"]) != 1:
                raise ValueError("mutation drift")
            files[path] = files[path].replace(m["before"], m["after"])
        for path, data in files.items():
            if (root / path).read_text() != data:
                (root / path).write_text(data)
        rows[name] = {}
        for key, args in CHECKS.items():
            rows[name][key] = run(root, work / f"{name}-{key}", args)
            print(name, key, rows[name][key], flush=True)
        save(work / "report.json", report)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    os.umask(0o077)
    main(parser.parse_args().work.resolve())
