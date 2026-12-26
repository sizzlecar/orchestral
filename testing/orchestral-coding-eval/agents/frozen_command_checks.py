"""Reconcile input handling, empty verification, steer and cancellation on the packaged CLI."""

import argparse
from pathlib import Path

import frozen_release_checks as frozen
import release_replay
from c_replay_audit import DRIVER, REFERENCE, read, save, sha

CASES = ("C02", "C07", "C11")
PREVIOUS = REFERENCE.parent / "2026-12-26-frozen-release-checks.json"


def check(args):
    work = args.work.resolve(strict=True)
    cli = args.cli.resolve(strict=True)
    previous = read(PREVIOUS)
    identity = {
        "revision": frozen.REVISION,
        "tree": frozen.verify_source(args.repository, work / "src"),
        "archive": sha(args.archive),
        "cli": sha(cli),
        "inventory": sha(REFERENCE),
        "driver": sha(DRIVER),
        "replay": sha(Path(release_replay.__file__)),
        "audit": sha(Path(frozen.__file__)),
    }
    assert identity["archive"] == frozen.ARCHIVE
    assert identity["cli"] == read(frozen.PACKAGE)["results"]["candidate"]["cli"]
    assert all(previous[key] == value for key, value in identity.items())
    assert not set(CASES).intersection(row["case"] for row in previous["rows"])
    inventory = release_replay.inventory(CASES)
    assert {case for case, _ in inventory.values()} == set(CASES)
    if args.run:
        release_replay.run(cli, work, CASES)
    checks = release_replay.audit(work / "logs", read(work / "receipt.json"), CASES)
    return {
        "scope": (
            "Five local repetitions of each selected test set. C02 and C11 include "
            "the shipped CLI and matching source tests. C07 covers the evaluator and "
            "runtime advisory only. No live-provider or client truthfulness credit."
        ),
        **identity,
        "previous": sha(PREVIOUS),
        "runner": sha(Path(__file__)),
        **checks,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("repository", "archive", "cli", "work", "out"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--run", action="store_true")
    opts = parser.parse_args()
    save(opts.out, check(opts))
