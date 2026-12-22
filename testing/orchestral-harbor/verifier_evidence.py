"""Bind candidate test identities to complete, independent Oracle verifier runs."""

import hashlib
import json
import re


def verifier_evidence(trial):
    verifier = trial / "verifier"
    ctrf = (verifier / "ctrf.json").read_bytes()
    stdout = (verifier / "test-stdout.txt").read_bytes()
    reward = (verifier / "reward.txt").read_text().strip()
    report = json.loads(ctrf)["results"]
    tests = report["tests"]
    summary = report["summary"]
    names = sorted((r["file_path"], r["name"]) for r in tests)
    count = len(tests)
    if (
        not count
        or len(set(names)) != count
        or any(not file or not name for file, name in names)
        or any(row["status"] != "passed" or row.get("retries", 0) for row in tests)
        or summary["tests"] != count
        or summary["passed"] != count
        or any(summary[key] != 0 for key in ("failed", "skipped", "pending", "other"))
        or float(reward) != 1.0
    ):
        raise ValueError("incomplete, ambiguous or failed verifier tests")
    output = stdout.decode(errors="replace")
    collected = re.findall(r"\bcollected (\d+) items?\b", output)
    actual = re.findall(
        r"^=+ (\d+) passed(?:, [0-9]+ warnings?)? in ", output, re.MULTILINE
    )
    if collected != [str(count)] or actual != collected:
        raise ValueError("pytest transcript differs from test report")
    return {
        "tests": count,
        "identities": hashlib.sha256(json.dumps(names).encode()).hexdigest(),
        "ctrf": hashlib.sha256(ctrf).hexdigest(),
        "stdout": hashlib.sha256(stdout).hexdigest(),
    }


def reference_tests(trials):
    verified = [verifier_evidence(trial) for trial in trials]
    if len(verified) != 3 or len({v["identities"] for v in verified}) != 1:
        raise ValueError("inconsistent verifier identities across reference runs")
    return verified
