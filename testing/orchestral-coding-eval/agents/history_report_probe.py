"""Replay the two real public libtest streams across a CLI restart, without model traffic."""

import argparse
import hashlib
from pathlib import Path
from unittest.mock import patch

import history_libtest_replay as source
import history_projection_probe as probe
from action_trace import load
from exercise_receipts import read
from exercises import HERE, save, sha

REFERENCE = HERE.parent / "reports/2026-12-26-history-libtest-replay.json"


def check(folder, binaries, parent):
    if not __debug__:
        raise ValueError("validation needs assertions")
    expected = read(REFERENCE)
    assert source.replay(folder) == expected
    reports = [
        a.result["stdout"]
        for a in load(folder, "orch", 2, expand_artifacts=False)
        if a.tool == "exec_command" and not a.error and source.projected(a.result)
    ]
    assert len(reports) == len(expected["projections"]) == 2
    rows = []
    for text, evidence in zip(reports, expected["projections"], strict=True):
        with patch.object(probe, "REPORT", text):
            cases = {k: probe.probe(v, parent, "report") for k, v in binaries.items()}
        assert cases["old"]["resumed_views"] == ["stdout"]
        assert cases["old"]["prefix_growth_bytes"] == evidence["saved_item_bytes"]
        assert cases["new"]["prefix_equal"]
        assert cases["new"]["resumed_views"] == ["stdout_parts"]
        rows.append(
            {
                "stdout_sha256": hashlib.sha256(text.encode()).hexdigest(),
                "test_names": evidence["names_restored"],
                "observed": cases,
            }
        )
    return {
        "scope": (
            "Only the two recorded public stdout streams, one per isolated session. "
            "The sandbox prints the bytes with cat. No historical commands, stderr, "
            "other tasks or model decisions are replayed. Compare each actual "
            "request prefix before and after restarting the packaged CLI."
        ),
        "reference": sha(REFERENCE),
        "driver": sha(Path(__file__)),
        "capture": sha(Path(probe.__file__)),
        "binary_sha256": {k: sha(v) for k, v in binaries.items()},
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ["attempt", "old", "new", "output"]:
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        raise FileExistsError(args.output)
    binaries = {k: getattr(args, k).resolve(strict=True) for k in ("old", "new")}
    save(args.output, check(args.attempt, binaries, args.output.parent))
