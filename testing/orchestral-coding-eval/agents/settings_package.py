"""Validate a packaged CLI against two concurrent clients and the prior archive."""

import sys
from pathlib import Path

import upgrade_probe
import verify_integration
from exercise_receipts import read
from exercises import save, sha
from retention_package import baseline

REVISION = "3f5bb92a620e7b3ca7f306242e0e8531694e1223"


def verify(result):
    assert result["baseline_extra_files"] == 2
    previous = baseline("retention-package")
    archive = result["archive"]
    assert archive["revision"] == REVISION
    assert result["prior"] == previous["archive"]["executable_sha256"]
    for key in ("archive", "documents", "embedded_files"):
        assert archive[key] == previous["archive"][key]
    assert len(set(result["onboarding"])) == 22
    assert set(result["onboarding"]) - set(previous["onboarding"]) == {
        "PASS read only configuration supports connection overrides",
        "PASS connection overrides leave shared settings untouched",
    }
    history = result["history"]
    assert history["binaries"] == [
        previous["history"]["binaries"][0],
        archive["executable_sha256"],
    ]
    for key in ("config", "settings", "runs", "driver"):
        assert history[key] == previous["history"][key], key
    assert result["events"] == {
        **previous["events"],
        "binary": archive["executable_sha256"],
    }
    assert result["upgrade_driver"] == sha(Path(upgrade_probe.__file__))
    rows = result["upgrades"]
    assert len(rows) == 8 and {
        (t["reverse"], t["interrupted"], t["verification"]) for t in rows
    } == {
        (a, b, c) for a in (False, True) for b in (False, True) for c in (False, True)
    }
    for row in rows:
        assert row["first_exit"] == row["exit"] == 0 and row["executions"] == 1
        assert not row["restored_with_prior"] and row["pinned"]


def result_stats(log):
    text = log.read_text()
    assert "AssertionError" in text and "'base.yaml'" in text
    return sum(
        line.startswith("+ ") and ".agent.override.yaml'" in line
        for line in text.splitlines()
    )


def collect(folder, old):
    archive = read(folder / "archive.json")
    root = folder / verify_integration.NAME
    exe = root / "orchestral"
    assert sha(folder / archive["archive"]) == archive["sha256"]
    assert sha(exe) == archive["executable_sha256"]
    assert sha(old) == baseline("retention-package")["archive"]["executable_sha256"]
    assert result_stats(folder / "red-current.log") == 2
    cfg = root / "configs/orchestral.cli.yaml"
    assert sha(cfg) == sha(old.parent / "configs/orchestral.cli.yaml")
    assert {str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()} == {
        "orchestral",
        *verify_integration.DOCS,
    }
    verifier = folder / "verify_integration.py"
    assert verifier.read_text() == Path(
        verify_integration.__file__
    ).read_text().replace(verify_integration.REVISION, REVISION)
    info = {
        "scope": "Apple Silicon release archive, isolated local endpoints. Two directions between 8604175 and 3f5bb92, pinned tool output limit. History controls compare to 6660a30. No external model calls or stage score.",
        "archive": archive,
        "baseline_extra_files": result_stats(folder / "red-current.log"),
        "onboarding_driver": sha(folder / "source/scripts/onboarding_smoke.cjs"),
        "prior": sha(old),
        "source": sha(folder / "orchestral-0.6.0-source.tar.gz"),
        "driver": sha(Path(__file__)),
        "verifier": sha(verifier),
        "onboarding": [
            s
            for s in (folder / "onboarding.log").read_text().splitlines()
            if s.startswith("PASS ")
        ],
        "history": read(folder / "control.json"),
        "events": read(folder / "events.json"),
        "upgrade_driver": sha(Path(upgrade_probe.__file__)),
        "upgrades": [
            {
                "reverse": reverse,
                "verification": verify_command,
                **upgrade_probe.check(
                    first, second, cfg, interrupted, True, verification=verify_command
                ),
            }
            for reverse, first, second in ((False, old, exe), (True, exe, old))
            for interrupted in (False, True)
            for verify_command in (False, True)
        ],
    }
    verify(info)
    return info


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    folder, old, target = map(Path, sys.argv[1:])
    save(target, collect(folder.resolve(), old.resolve()))
