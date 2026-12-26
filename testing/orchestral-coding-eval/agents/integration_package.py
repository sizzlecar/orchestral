"""Bind focused offline checks to the exact Apple Silicon CLI used by the live trial."""

import sys
from pathlib import Path

import cargo_handoff
import notice_probe
import unittest_events
import verify_integration
from exercise_receipts import read
from exercises import save, sha


def audit(job):
    data = read(job / "package.json")
    assert data["revision"] == verify_integration.REVISION
    assert sha(job / data["archive"]) == data["sha256"]
    folder = job / verify_integration.NAME
    cli = folder / "orchestral"
    program = sha(cli)
    live = read(job / "selection2/checked.json")
    assert (
        program
        == data["executable_sha256"]
        == live["plan"]["clients"]["orch"]["sha256"]
    )
    notices = read(job / "notices.json")
    assert notices["binaries"] == [live["plan"]["clients"]["prior"]["sha256"], program]
    assert sha(Path(notice_probe.__file__)) == notices["driver"]
    events = read(job / "events.json")
    assert (
        events["binary"] == program
        and sha(Path(unittest_events.__file__)) == events["driver"]
    )
    assert events["helper"] == sha(folder / "examples/verify_unittest.py")
    onboarding = (job / "onboarding.log").read_text().splitlines()
    passed = [s for s in onboarding if s.startswith("PASS ")]
    assert len(passed) == len(set(passed)) == 20
    return {
        "scope": "Focused checks with the extracted executable and a fixed local response server. Not a full C replay.",
        "package": data,
        "onboarding": passed,
        "events": events,
        "notices": notices,
        "test_selection": sha(job / "selection2/checked.json"),
        "scripts": {
            Path(m.__file__).name: sha(Path(m.__file__))
            for m in (cargo_handoff, verify_integration)
        },
        "driver": sha(Path(__file__)),
        "environment_rejections": cargo_handoff.environment_boundary(cli),
        "cargo": [
            {
                "modified": changed,
                **cargo_handoff.observe(
                    cli, cargo_handoff.TEST, cargo_handoff.SETTINGS, changed
                ),
            }
            for changed in (False, True)
        ],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[2]), audit(Path(sys.argv[1])))
