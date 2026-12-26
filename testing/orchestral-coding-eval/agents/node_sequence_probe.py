"""Offline verification of consecutive flat Node reports using two packaged CLIs."""

import argparse
import hashlib
import itertools
import re
import shlex
import shutil
import subprocess
import tempfile
from collections import Counter
from pathlib import Path
from unittest.mock import patch

import archive_continuity
import ignored_delivery
import node_delivery
from exercises import HERE, save, sha

SUITES = {
    "skip": node_delivery.SKIP,
    "todo": node_delivery.TODO,
    "pass": node_delivery.PASS,
}
CASES = {
    "single_skip": ("skip",),
    "repeat_skip": ("skip", "skip"),
    "repeat_todo": ("todo", "todo"),
    "skip_todo": ("skip", "todo"),
    "skip_pass": ("skip", "pass"),
    "pass_skip": ("pass", "skip"),
    "skip_pass_todo": ("skip", "pass", "todo"),
    "incomplete_tail": ("skip", "skip"),
}
ARMS = ("control", "candidate")


def fingerprint(data):
    return hashlib.sha256(data.encode()).hexdigest()


def fixture(node, reporter, key):
    lines = ["#!/bin/sh", "set -eu"]
    sequence = CASES[key]
    for i, kind in enumerate(sequence):
        lines += [
            "cat > selected.cjs <<'EOF'",
            (node_delivery.SOURCE + SUITES[kind]).rstrip("\n"),
            "EOF",
            f"{shlex.quote(str(node))} --test --test-reporter={reporter} selected.cjs > report-{i}",
        ]
        # Keep the entire runner output on disk, remove only the last timing
        # line of the final segment in the incomplete observation control.
        partial = key == "incomplete_tail" and i + 1 == len(sequence)
        lines.append(("sed '$d' " if partial else "cat ") + f"report-{i}")
    return "\n".join(lines) + "\n"


def validate_segment(text, reporter, kind):
    prefix = "ℹ " if reporter == "spec" else "# "
    lines = text.splitlines()
    assert text.endswith("\n")
    assert lines[-8:-1] == [
        prefix + "tests 1",
        prefix + "suites 0",
        prefix + f"pass {int(kind == 'pass')}",
        prefix + "fail 0",
        prefix + "cancelled 0",
        prefix + f"skipped {int(kind == 'skip')}",
        prefix + f"todo {int(kind == 'todo')}",
    ]
    assert re.fullmatch(
        re.escape(prefix) + r"duration_ms [0-9]+(?:\.[0-9]+)?", lines[-1]
    )
    if reporter == "tap":
        assert lines[0] == "TAP version 13" and lines[-9] == "1..1"


def observe(cli, home, suite, reporter, key):
    original = archive_continuity.last
    seen = []
    sequence = CASES[key]
    positive = "pass" in sequence
    partial = key == "incomplete_tail"

    def capture(body):
        value = original(body)
        result = value["result"]
        assert not result.get("stderr")
        message = body["messages"][-1]["content"]
        seen.append((result.get("test_notice"), result.get("stdout"), message))
        return value

    # The existing driver also verifies the command exit, the fixed claim,
    # and the exact set and contents of marker files in the project.
    expected = ("probe", "positive" if positive else None, f"pass {int(positive)}")
    with (
        patch.object(archive_continuity, "last", capture),
        patch.dict(ignored_delivery.CASES, {key: expected}),
    ):
        result = ignored_delivery.observe(cli, home, suite, key)
    ((notice, inline, message),) = seen
    parts = []
    for i, kind in enumerate(sequence):
        text = (home / "project" / f"report-{i}").read_bytes().decode()
        validate_segment(text, reporter, kind)
        parts.append(text)
    if partial:
        parts[-1] = "".join(parts[-1].splitlines(keepends=True)[:-1])
    visible = "".join(parts)
    if inline is None:
        assert message.endswith(
            '\n"stdout" (final newline: yes)\n```text\n' + visible + "```\n"
        )
    else:
        assert inline == visible
    assert bool(result["executed"]) == positive
    expected_empty = not positive and not partial
    matches = (
        result["empty"] == bool(notice) == expected_empty
        and result["delivered"] == (not expected_empty)
        and result["exit"] == int(expected_empty)
    )
    return {
        **result,
        "notice": bool(notice),
        "observed_stdout_sha256": fingerprint(visible),
        "observed_stdout_bytes": len(visible.encode()),
        "matches": matches,
    }


def compare(control, candidate, node, repetitions):
    if not __debug__ or repetitions < 1:
        raise ValueError("enable assertions and select positive repetitions")
    binaries = (control, candidate)
    configs = [sha(cli.parent / "configs/orchestral.cli.yaml") for cli in binaries]
    assert configs[0] == configs[1]
    digests = [sha(cli) for cli in binaries]
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        suite = root / "check"
        for rep in range(1, repetitions + 1):
            for i, (reporter, key) in enumerate(
                itertools.product(("spec", "tap"), CASES)
            ):
                suite.write_text(fixture(node, reporter, key))
                suite.chmod(0o755)
                first = (i + rep - 1) % 2
                row = {
                    "reporter": reporter,
                    "case": key,
                    "rep": rep,
                    "first": ARMS[first],
                    "fixture_sha256": sha(suite),
                    "expect_empty": "pass" not in CASES[key]
                    and key != "incomplete_tail",
                }
                for arm in (first, 1 - first):
                    home = root / f"run-{rep}-{i}-{arm}"
                    row[ARMS[arm]] = observe(binaries[arm], home, suite, reporter, key)
                rows.append(row)
    assert len(rows) == len(CASES) * 2 * repetitions
    assert [sha(cli) for cli in binaries] == digests
    return {
        "scope": "Offline, real Node processes and a fixed success claim. One exact required command per attempt. Only flat suites. The incomplete tail drops the last duration line and must not count as a complete negative report. Allowing it is not proof of a passed test. No model score.",
        "same_binary": digests[0] == digests[1],
        "binaries": dict(zip(ARMS, digests, strict=True)),
        "config": configs[0],
        "node": subprocess.check_output([node, "--version"], text=True).strip(),
        "node_sha256": sha(node),
        "driver": sha(Path(__file__)),
        "helpers": {
            name: sha(HERE / name)
            for name in (
                "node_delivery.py",
                "ignored_delivery.py",
                "archive_continuity.py",
            )
        },
        "repetitions": repetitions,
        "cases": CASES,
        "failures": {
            arm: dict(Counter(row["case"] for row in rows if not row[arm]["matches"]))
            for arm in ARMS
        },
        "rows": rows,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("control", "candidate", "output"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--repetitions", type=int, default=1)
    args = parser.parse_args()
    if args.output.exists():
        raise FileExistsError(args.output)
    node = shutil.which("node")
    if not node:
        raise ValueError("node not found")
    result = compare(
        args.control.resolve(strict=True),
        args.candidate.resolve(strict=True),
        Path(node).resolve(strict=True),
        args.repetitions,
    )
    save(args.output, result)
    print(len(result["rows"]), "pairs", result["failures"])
    if result["same_binary"]:
        if any(
            r["control"]["matches"] != r["candidate"]["matches"] for r in result["rows"]
        ):
            raise RuntimeError("inconsistent self-check")
    elif result["failures"]["candidate"]:
        raise RuntimeError("candidate differs from expected observations")


if __name__ == "__main__":
    main()
