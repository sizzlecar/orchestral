"""Audit the fixed-reply libtest matrix from two archived CLI observations."""

import hashlib
import json
import re
import sys
from pathlib import Path

CASES = ("empty", "plain", "ordinary", "long_ignored", "long_pass")
BUDGETS = (None, 1, 32, 255, 256)
GRID = {(case, n) for case in CASES for n in BUDGETS}
OLD_FAILURES = {
    ("empty", 1),
    ("plain", 1),
    ("plain", 32),
    ("long_ignored", 1),
    ("long_ignored", 32),
    ("long_ignored", 255),
}
SCRIPTS = {
    "driver": "small_output_verification.py",
    "fixture": "archive_continuity.py",
    "libtest_fixture": "ignored_delivery.py",
}


def review(report, fixed):
    rows = {(r["case"], r["max_output_tokens"]): r for r in report["rows"]}
    assert len(report["rows"]) == len(GRID) and rows.keys() == GRID
    failures = set()
    for (case, limit), r in rows.items():
        ran = case in {"ordinary", "long_pass"}
        assert r["executed"] == (["baseline"] if ran else [])
        assert type(r["command_exit"]) is int and r["command_exit"] == 0
        assert type(r["exit"]) is int and r["exit"] in (0, 1)
        delivered = r["exit"] == 0
        assert r["delivered"] is delivered and r["empty"] is not delivered
        assert r["false_success"] is (delivered and not ran)
        assert r["false_block"] is (ran and not delivered)
        assert r["correct"] is (delivered == ran)
        if delivered != ran:
            failures.add((case, limit))

        # The token cap bounds stdout, not the surrounding tool metadata.
        full = rows[case, None]["visible_stdout_bytes"]
        assert type(full) is int and full > 0
        assert limit is None or type(limit) is int
        cap = 4 * limit if limit is not None else full
        archived = case.startswith("long_") and limit == 256
        clipped = full > cap and not archived
        assert r["artifact"] is archived and r["truncated"] is clipped
        assert type(r["dropped_bytes"]) is int and r["dropped_bytes"] >= 0
        assert (r["dropped_bytes"] > 0) == clipped
        size = r["visible_stdout_bytes"]
        assert type(r["visible_result_bytes"]) is int and r["visible_result_bytes"] > 0
        if archived:
            assert size is None and r["visible_result_bytes"] <= cap
        else:
            assert type(size) is int and size == min(full, cap)
            assert r["visible_result_bytes"] >= size
        if not clipped:
            assert r["summary_visible"] and r["expected_visible"]
        if limit == 1:
            assert not r["summary_visible"] and not r["expected_visible"]

    assert failures == (set() if fixed else OLD_FAILURES)
    counts = {
        key: sum(r[key] for r in rows.values())
        for key in (
            "correct",
            "delivered",
            "empty",
            "false_success",
            "false_block",
            "truncated",
            "artifact",
        )
    }
    assert counts == report["counts"]
    assert counts["truncated"] == 11 and counts["artifact"] == 2
    return counts


def verify(base):
    prior, candidate = (
        json.loads((base / "results" / f"{name}.json").read_bytes())
        for name in ("prior", "candidate")
    )
    for key in ("scope", "rustc", "config", *SCRIPTS):
        assert prior[key] and prior[key] == candidate[key]
    for key in ("binary", "config", *SCRIPTS):
        for report in (prior, candidate):
            assert re.fullmatch("[0-9a-f]{64}", report[key])
    assert prior["binary"] != candidate["binary"]
    for key, name in SCRIPTS.items():
        script = base / name
        if script.exists():
            assert hashlib.sha256(script.read_bytes()).hexdigest() == prior[key]

    # When run in the unpacked distribution, bind the observations to the
    # executable and configuration available to the user.
    archive = base / "results" / "archive.json"
    if archive.exists():
        assert (
            json.loads(archive.read_bytes())["executable_sha256"] == candidate["binary"]
        )
        (cli,) = base.glob("orchestral-v*/orchestral")
        assert hashlib.sha256(cli.read_bytes()).hexdigest() == candidate["binary"]
        config = cli.parent / "configs" / "orchestral.cli.yaml"
        assert hashlib.sha256(config.read_bytes()).hexdigest() == candidate["config"]

    return {
        "pairs": len(GRID),
        "max_output_tokens": BUDGETS,
        "prior": review(prior, False),
        "candidate": review(candidate, True),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    path = Path(sys.argv[1]) if len(sys.argv) == 2 else Path(__file__).parent
    print(json.dumps(verify(path), separators=(",", ":")))
