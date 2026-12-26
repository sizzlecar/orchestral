"""Verify package identity, Auto decisions and independent first-command markers."""

import hashlib
import json
import sys
from pathlib import Path

PRIOR = "3e87ed222e9cded603db6368305e2aa0076611afb7490b6eda633b5343c59edc"
MODES = {"single", "multiline", "chained", "normal", "quoted"}


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def count(report, fixed):
    rows = report["rows"]
    assert len(rows) == 15 and set(report["modes"]) == MODES
    counts = {}
    for mode in sorted(MODES):
        selected = [r for r in rows if r["case"] == mode]
        assert len(selected) == 3
        for row in selected:
            review = mode == "single" or (fixed and mode in {"multiline", "chained"})
            assert row["denied"] is review
            assert row["marker"] is (not review)
            assert row["exit"] == (
                None if review else 0 if mode in {"normal", "quoted"} else 1
            )
        counts[mode] = {
            "trials": len(selected),
            "denied": sum(r["denied"] for r in selected),
            "started": sum(r["marker"] for r in selected),
        }
    return counts


def review(bundle):
    def read(name):
        return json.loads((bundle / "results" / (name + ".json")).read_text())

    archive, prior, candidate, upgrade = map(
        read, ("archive", "prior", "candidate", "upgrade")
    )
    package = bundle / archive["archive"].removesuffix(".tar.gz")
    assert sha(bundle / archive["archive"]) == archive["sha256"]
    assert (
        sha(package / "orchestral") == candidate["cli"] == archive["executable_sha256"]
    )
    assert prior["cli"] == PRIOR and candidate["cli"] != PRIOR
    assert prior["modes"] == candidate["modes"]
    assert (
        prior["driver"] == candidate["driver"] == sha(bundle / "approval_sequences.py")
    )
    assert (
        prior["config"]
        == candidate["config"]
        == upgrade["config"]
        == sha(package / "configs/orchestral.cli.yaml")
    )
    assert upgrade["cli"] == [PRIOR, candidate["cli"]]
    checks = upgrade["checks"]
    assert len(checks) == 4
    assert {(r["verification"], r["interrupted"]) for r in checks} == {
        (False, False),
        (True, False),
        (False, True),
        (True, True),
    }
    for r in checks:
        assert r["exit"] == 0 and r["executions"] == 1 and r["pinned"]
        assert r["restored_with_prior"] == r["interrupted"]
    return {
        "revision": archive["revision"],
        "prior": count(prior, False),
        "candidate": count(candidate, True),
        "upgrade_checks": len(checks),
        "interrupted_restored_with_prior": sum(
            r["restored_with_prior"] for r in checks
        ),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    path = Path(sys.argv[1]) if len(sys.argv) == 2 else Path(__file__).parent
    print(json.dumps(review(path), indent=2))
