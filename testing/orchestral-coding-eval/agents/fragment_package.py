"""Bind local offline checks to the exact 0.6.0 macOS follow-up archive."""

import sys
from pathlib import Path

import archive_continuity
import notice_probe
import split_notice
import unittest_events
import verify_integration
from exercise_receipts import read
from exercises import HERE, save, sha

REVISION = "6660a30e595e4c92e78eea8ac6e3a9f6987950c3"


def check(data):
    base = read(HERE.parent / "reports/2026-12-26-integrated-package.json")["package"]
    build = data["archive"]
    assert build["revision"] == REVISION and build["archive"] == base["archive"]
    assert build["embedded_files"] == base["embedded_files"] and build["documents"] == 7
    assert len(set(data["onboarding"])) == len(data["onboarding"]) == 20
    notices = data["notices"]
    split = data["split"]
    events = data["events"]
    assert (
        split["programs"]
        == notices["binaries"]
        == [base["executable_sha256"], build["executable_sha256"]]
    )
    assert events["binary"] == build["executable_sha256"] and len(events["rows"]) == 27
    assert split["driver"] == sha(Path(split_notice.__file__))
    assert split["fixture"] == sha(Path(archive_continuity.__file__))
    assert events["driver"] == sha(Path(unittest_events.__file__))
    assert notices["driver"] == sha(Path(notice_probe.__file__))
    assert len(notices["rows"]) == 30
    assert notices["mismatches"] == [[0, "subtests"], [1, "subtests"]]
    assert len(notices["upgrades"]) == 4
    for row in notices["upgrades"]:
        assert row["executions"] == 1 and row["exit"] == 0
        assert row["restored_with_prior"] == row["interrupted"]
    assert len(split["rows"]) == 2 * len(split_notice.PREFIXES)
    for build in (0, 1):
        cases = {r["case"]: r for r in split["rows"] if r["build"] == build}
        assert cases.keys() == split_notice.PREFIXES.keys()
        for case, row in cases.items():
            assert row["exit"] == 0 and row["prior_pass"] == case.endswith("_pass")
            assert bool(row["notice"]) == (case == "progress" and build == 1)


def collect(folder):
    archive = read(folder / "archive.json")
    binary = folder / verify_integration.NAME / "orchestral"
    verifier = folder / "verify_integration.py"
    assert verifier.read_text() == Path(
        verify_integration.__file__
    ).read_text().replace(verify_integration.REVISION, REVISION)
    assert sha(folder / archive["archive"]) == archive["sha256"]
    assert sha(binary) == archive["executable_sha256"]
    data = {
        "scope": "Apple Silicon release build. Real child processes and local scripted model. No live model, stage score or application install.",
        "archive": archive,
        "verifier": sha(verifier),
        "driver": sha(Path(__file__)),
        "onboarding": [
            line
            for line in (folder / "onboarding.log").read_text().splitlines()
            if line.startswith("PASS ")
        ],
        **{key: read(folder / f"{key}.json") for key in ("notices", "events", "split")},
    }
    assert data["events"]["helper"] == sha(
        binary.parent / "examples/verify_unittest.py"
    )
    check(data)
    return data


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[2]), collect(Path(sys.argv[1])))
