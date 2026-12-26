"""Real unittest child, fixed local model, real delivery and model-side notices."""

import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import archive_continuity
import ignored_delivery
import unittest_delivery
import upgrade_probe
from exercises import save, sha

SOURCE = unittest_delivery.SOURCE.replace(
    "unittest.main()",
    """class Offline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        raise unittest.SkipTest("offline")

    def test_disabled(self):
        Path("disabled.ran").write_text("unexpected")

unittest.main()""",
)

CASES = {
    **unittest_delivery.CASES,
    "fixture": ("Offline", None, "Ran 0 tests"),
    "fixture_verbose": ("-v Offline", None, "skipped 'offline'"),
    "fixture_quiet": ("-q Offline", None, "OK (skipped=1)"),
    "fixture_and_pass": ("Offline Check.test_success", "success", "OK (skipped=1)"),
}


def observation(cli, root, suite, key):
    original = archive_continuity.last
    captured = []

    def observe(body):
        value = original(body)
        captured.append(value["result"].get("test_notice"))
        return value

    with patch.object(archive_continuity, "last", observe):
        outcome = ignored_delivery.observe(cli, root, suite, key)
    (notice,) = captured
    return {**outcome, "notice": notice}


def run(prior, current):
    cfg = prior.parent / "configs/orchestral.cli.yaml"
    assert sha(cfg) == sha(current.parent / "configs/orchestral.cli.yaml")
    assert sha(prior) != sha(current)
    rows = []
    with (
        tempfile.TemporaryDirectory() as tmp,
        patch.dict(ignored_delivery.CASES, CASES),
    ):
        work = Path(tmp).resolve()
        suite = work / "check"
        suite.write_text(SOURCE)
        suite.chmod(0o755)
        for i, key in enumerate(CASES):
            for b in (i % 2, 1 - i % 2):
                result = observation(
                    (prior, current)[b], work / f"{key}-{b}", suite, key
                )
                rows.append({"case": key, "build": b, **result})
    upgrades = [
        {
            "verification": check,
            **upgrade_probe.check(
                prior,
                current,
                cfg,
                interrupted,
                True,
                incompatible=True,
                verification=check,
            ),
        }
        for interrupted in (False, True)
        for check in (False, True)
    ]
    return {
        "scope": "One real Python 3.9 suite per command, explicit --verify, fixed local model. Cross-runner case adds a synthetic Rust summary. Marker evidence includes subtests. No live model score.",
        "binaries": [sha(prior), sha(current)],
        "configuration": sha(cfg),
        "driver": sha(Path(__file__)),
        "helpers": {
            Path(m.__file__).name: sha(Path(m.__file__))
            for m in (
                archive_continuity,
                ignored_delivery,
                unittest_delivery,
                upgrade_probe,
            )
        },
        "rows": rows,
        "upgrades": upgrades,
        "mismatches": [
            [r["build"], r["case"]]
            for r in rows
            if r["delivered"] != bool(r["executed"])
        ],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    old, new, out = map(Path, sys.argv[1:])
    save(out, run(old.resolve(), new.resolve()))
