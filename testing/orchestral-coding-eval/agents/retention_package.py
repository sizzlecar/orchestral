"""Bind the offline runtime checks to a specific extracted macOS archive."""

import sys
from pathlib import Path

import verify_integration
from exercise_receipts import read
from exercises import HERE, save, sha

REVISION = "8604175f95d7fd3c7ee08be3bb753b4e771a3bb6"
REPORTS = HERE.parent / "reports"


def baseline(name):
    return read(REPORTS / f"2026-12-26-{name}.json")


def check(item):
    build = item["archive"]
    old = baseline("fragment-package")
    assert (
        build["revision"] == REVISION and build["archive"] == old["archive"]["archive"]
    )
    assert build["documents"] == 7 and build["embedded_files"] == 17
    assert item["onboarding"] == old["onboarding"] and len(item["onboarding"]) == 20
    clients = [old["archive"]["executable_sha256"], build["executable_sha256"]]
    assert clients[0] != clients[1]
    expected = baseline("retained-history")
    history = item["history"]
    assert history["binaries"] == clients
    assert history["driver"] == sha(HERE / "retained_history.py")
    assert (
        history["config"] == expected["config"]
        and history["settings"] == expected["settings"]
    )
    assert history["runs"] == expected["runs"] and len(history["runs"]) == 26
    native = item["native"]
    previous = baseline("fixture-recovery")
    assert native["binaries"] == clients
    assert native["driver"] == sha(HERE / "notice_probe.py")
    for key in ("configuration", "rows", "mismatches", "upgrades"):
        assert native[key] == previous[key], key
    counts = item["counts"]
    assert counts["driver"] == sha(HERE / "fixture_counts.py")
    assert counts["programs"] == clients
    for row, reference in zip(
        counts["rows"], baseline("fixture-counts")["rows"], strict=True
    ):
        for key in ("version", "case", "marker", "event_exit", "delivered"):
            assert row[key] == reference[key], key
    events = item["events"]
    assert events["binary"] == clients[1]
    assert events["driver"] == sha(HERE / "unittest_events.py")
    assert events["helper"] == counts["helper"] == baseline("unittest-events")["helper"]
    assert events["rows"] == baseline("unittest-events")["rows"]
    for row in events["rows"]:
        assert row["delivered"] == (row["command_exit"] == 0 and row["marker"])


def collect(root):
    verifier = root / "verify_integration.py"
    assert verifier.read_text() == Path(
        verify_integration.__file__
    ).read_text().replace(verify_integration.REVISION, REVISION)
    archive = read(root / "archive.json")
    unpacked = root / verify_integration.NAME
    assert archive["sha256"] == sha(root / archive["archive"])
    assert archive["executable_sha256"] == sha(unpacked / "orchestral")
    data = {
        "scope": "Local Apple Silicon release build. Fixed model replies and independent child process checks. Matching a historical limitation does not make it a pass. No live model or stage credit.",
        "archive": archive,
        "source": sha(root / "orchestral-0.6.0-source.tar.gz"),
        "verifier": sha(verifier),
        "driver": sha(Path(__file__)),
        "onboarding": [
            s
            for s in (root / "onboarding.log").read_text().splitlines()
            if s.startswith("PASS ")
        ],
        "history": read(root / "control.json"),
        "native": read(root / "notices.json"),
        "counts": read(root / "counts.json"),
        "events": read(root / "events.json"),
    }
    assert data["events"]["helper"] == sha(unpacked / "examples/verify_unittest.py")
    check(data)
    return data


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[2]), collect(Path(sys.argv[1])))
