"""Collect delivery results from extracted macOS CLIs and unmodified local unittest."""

import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import expected_failures
import fixture_counts
import ignored_delivery
import notice_probe
import verify_integration
from exercise_receipts import read
from exercises import save, sha


def direct(prior, current):
    rows = []
    cases = {
        name: (args, "success" if expected else None, "Ran ")
        for name, (args, expected) in expected_failures.CASES.items()
    }
    with (
        tempfile.TemporaryDirectory() as tmp,
        patch.dict(ignored_delivery.CASES, cases),
    ):
        root = Path(tmp).resolve()
        suite = root / "suite"
        suite.write_text(
            """#!/bin/sh
exec /usr/bin/python3 -B - "$@" <<'END'
"""
            + fixture_counts.SOURCE
            + expected_failures.EXTRA
            + "\nunittest.main()\nEND\n"
        )
        suite.chmod(0o755)
        for i, name in enumerate(cases):
            for version in (i % 2, 1 - i % 2):
                row = notice_probe.observation(
                    (prior, current)[version], root / f"{name}-{version}", suite, name
                )
                assert row["delivered"] == (version == 0 or bool(row["executed"]))
                assert row["empty"] == bool(row["notice"]) == (row["exit"] != 0)
                rows.append({"case": name, "build": version, **row})
    return rows


def collect(folder, prior):
    archive = read(folder / "archive.json")
    current = folder / verify_integration.NAME / "orchestral"
    assert sha(current) == archive["executable_sha256"]
    assert sha(folder / archive["archive"]) == archive["sha256"]
    reports = read(folder / "expected.json")
    native = read(folder / "recovery.json")
    assert reports["programs"] == native["binaries"] == [sha(prior), sha(current)]
    return {
        "scope": "Extracted Apple Silicon packages. Direct runs execute the local system Python command under --verify. Reports replay identical output from two Python versions. Native controls cover preexisting cases and upgrade behavior. Fixed local model only.",
        "archive": archive,
        "driver": sha(Path(__file__)),
        "source": sha(folder / "orchestral-0.6.0-source.tar.gz"),
        "verifier": sha(folder / "verify_integration.py"),
        "onboarding": [
            line
            for line in (folder / "onboarding.log").read_text().splitlines()
            if line.startswith("PASS ")
        ],
        "reports": reports,
        "native": native,
        "direct": direct(prior, current),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    folder, prior, output = map(Path, sys.argv[1:])
    save(output, collect(folder.resolve(), prior.resolve()))
