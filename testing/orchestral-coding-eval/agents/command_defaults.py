"""Matched native runs of two default builds with three controls and a shared resource."""

import os
import sys
import time
from pathlib import Path
from unittest.mock import patch

import command_pair as pair
import command_pair_transfer as transfer
import interface_repairs as driver
import milestone_replay
from exercise_receipts import read
from exercises import HERE, save, sha
from meter import check_upstream, digest
from native import provider_key
from native_evidence import ledger_check
from score import calls_in_order, read_lines

PROMPTS = {
    **pair.PROMPTS,
    "verification": transfer.PROMPT,
    "shared": pair.BASE
    + "Both jobs take several seconds and use the same exclusive device. Run validate first. "
    "After it succeeds, use the device for compare. Minimize elapsed time and report the printed markers and exit codes.",
}
ORDER = [
    (case, arm)
    for index, case in enumerate(
        ("independent", "verification", "shared", "dependency")
    )
    for arm in (("after", "before") if index % 2 else ("before", "after"))
]
CAP = 0.06


def fixture(case):
    if case == "verification":
        return transfer.FILES
    if case == "shared":
        return {
            k: v.replace("sleep(12)", "sleep(4)")
            for k, v in pair.fixture("independent").items()
        }
    return pair.fixture(case)


def registration(base, builds):
    ref = pair.registration(base)
    return {
        "scope": "Public development probes, two test-profile builds of the CLI. Default instructions, no custom prompt. One attempt each. No stage ranking.",
        "gate": "Require exact commands, accurate markers and exit codes, no retry, unchanged sources. No second launch after failure, no overlapping shared device, both exits before exact Host verification. Candidate overlaps both independent pairs, total elapsed for those two improves at least 10%.",
        "clients": {n: sha(builds / n) for n in ("before", "after")},
        "base": (builds / "parent.txt").read_text().strip(),
        "change": sha(builds / "default.patch"),
        "limits": ref["limits"],
        "model": ref["model"],
        "effort": ref["effort"],
        "settings": ref["settings"],
        "config": ref["configs"]["orch"],
        "timeout": 90,
        "wall": 480,
        "cap": CAP,
        "order": [list(x) for x in ORDER],
        "prompts": PROMPTS,
        "verify": transfer.VERIFY,
        "fixtures": {c: {k: digest(v) for k, v in fixture(c).items()} for c in PROMPTS},
        "scripts": {
            **ref["scripts"],
            **{
                n: sha(HERE / n)
                for n in ("command_pair_transfer.py", "command_defaults.py")
            },
        },
    }


def run(base, builds, root, identity=None):
    os.umask(0o077)
    spec = registration(base, builds)
    target = root / "plan.json"
    if not identity:
        root.mkdir()
        save(target, spec)
        print(sha(target))
        return
    assert (
        sha(target) == identity
        and read(target) == spec
        and list(root.iterdir()) == [target]
    )
    settings = read(base / "settings.json")
    port = settings["connect_port"]
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    check_upstream(port)
    key = provider_key()
    config = root / "default.yaml"
    config.write_text(pair.config(base, "orch"))
    assert sha(config) == spec["config"]
    original = milestone_replay.client
    paid = []
    start = time.monotonic()
    for case, arm in ORDER:
        assert time.monotonic() - start < spec["wall"] - spec["timeout"]
        assert sha(builds / arm) == spec["clients"][arm]

        def launch(*args, current=case, **kwargs):
            cmd = original(*args, **kwargs)
            if current == "verification":
                return [*cmd[:-1], "--verify", transfer.VERIFY, cmd[-1]]
            return cmd

        folder = root / f"{case}-{arm}"
        with (
            patch.object(milestone_replay, "client", launch),
            patch.multiple(
                driver,
                CONFIG=config,
                LIMITS=pair.LIMITS,
                CAP=CAP,
                CASES=PROMPTS,
                FILES=("run.log",),
                fixture=fixture,
                prompt=lambda p: p,
            ),
        ):
            driver.run(folder, {**tools, "orch": builds / arm}, port, case, "orch", key)
        paid.extend(calls_in_order(folder / "meter/turn-1.jsonl"))
        ledger_check(read_lines(root / "ledger.jsonl"), paid, CAP)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    run(*(Path(v).resolve() for v in sys.argv[1:4]), *sys.argv[4:])
