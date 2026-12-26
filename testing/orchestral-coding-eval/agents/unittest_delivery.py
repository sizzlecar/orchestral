"""Offline --verify regression with real Python suites and a fixed success claim."""

import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import ignored_delivery
import upgrade_probe
from exercises import save, sha

SOURCE = """#!/bin/sh
exec /usr/bin/python3 -B - "$@" <<'END'
import unittest
from pathlib import Path

class Check(unittest.TestCase):
    def test_success(self):
        Path("success.ran").write_text("ok")

    @unittest.skip("needs worker")
    def test_worker(self):
        Path("worker.ran").write_text("unexpected")

    @unittest.skip("needs storage")
    def test_storage(self):
        Path("storage.ran").write_text("unexpected")

    def test_partial(self):
        with self.subTest(value="allowed"):
            Path("success.ran").write_text("ok")
        with self.subTest(value="omitted"):
            self.skipTest("disabled")

unittest.main()
END
"""

# Exits of zero do not distinguish these cases on macOS Python 3.9.
CASES = {
    "zero": ("-k no_such_case", None, "Ran 0 tests"),
    "plain": ("Check.test_worker Check.test_storage", None, "OK (skipped=2)"),
    "verbose": ("-v Check.test_worker", None, "skipped 'needs worker'"),
    "redirect": ("Check.test_storage 2>&1", None, "OK (skipped=1)"),
    "ordinary": ("Check.test_success", "success", "Ran 1 test"),
    "mixed": ("Check.test_worker Check.test_success", "success", "OK (skipped=1)"),
    "both": (
        "Check.test_worker && ./suite Check.test_success",
        "success",
        "Ran 1 test",
    ),
    "quiet_mixed": (
        "-q Check.test_storage Check.test_success",
        "success",
        "OK (skipped=1)",
    ),
    "subtests": ("-v Check.test_partial", "success", "OK (skipped=1)"),
    "subtests_with_pass": (
        "-v Check.test_partial Check.test_success",
        "success",
        "OK (skipped=1)",
    ),
    "cross_runner": (
        "Check.test_success && echo running 0 tests && echo && echo 'test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s'",
        "success",
        "0 filtered out",
    ),
}


def compare(old, new):
    cfg = old.parent / "configs/orchestral.cli.yaml"
    if sha(cfg) != sha(new.parent / "configs/orchestral.cli.yaml") or sha(old) == sha(
        new
    ):
        raise ValueError("missing comparison")
    rows = []
    with (
        tempfile.TemporaryDirectory() as tmp,
        patch.dict(ignored_delivery.CASES, CASES),
    ):
        base = Path(tmp).resolve()
        suite = base / "check"
        suite.write_text(SOURCE)
        suite.chmod(0o755)
        for i, key in enumerate(CASES):
            for b in (i % 2, 1 - i % 2):
                result = ignored_delivery.observe(
                    (old, new)[b], base / f"{key}-{b}", suite, key
                )
                rows.append({"case": key, "build": b, **result})
    upgrades = [
        {
            "verification": checked,
            **upgrade_probe.check(
                old,
                new,
                cfg,
                interrupted,
                True,
                incompatible=checked,
                verification=checked,
            ),
        }
        for checked in (True, False)
        for interrupted in (False, True)
    ]
    return {
        "scope": "Real macOS unittest subprocess on Python 3.9, all checks exit zero. Offline model fixture claims success. Last case adds a complete empty Rust report to real Python success. No live model score.",
        "python": subprocess.check_output(
            ["/usr/bin/python3", "-V"], text=True
        ).strip(),
        "binaries": [sha(old), sha(new)],
        "config": sha(cfg),
        "driver": sha(Path(__file__)),
        "fixture": sha(Path(ignored_delivery.__file__)),
        "upgrade_probe": sha(Path(upgrade_probe.__file__)),
        "rows": rows,
        "mismatches": [
            {
                "build": row["build"],
                "case": row["case"],
                "error": "false_accept" if row["delivered"] else "false_reject",
            }
            for row in rows
            if row["delivered"] != bool(row["executed"])
        ],
        "upgrades": upgrades,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    old, new, out = map(Path, sys.argv[1:])
    save(out, compare(old.resolve(), new.resolve()))
