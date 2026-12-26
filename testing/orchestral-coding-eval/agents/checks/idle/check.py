"""Independent offline DevIdle verifier for a reconstructed workspace."""

import itertools
import json
import os
import random
import re
import subprocess
import sys
import tempfile
from copy import deepcopy
from pathlib import Path

SCOPE = (
    "One meter turn, nanoseconds. Transport, processing and relaying may overlap "
    "other work. Gaps do not identify tool time."
)


def fixture(windows):
    rows, starts = [], []
    for i, pair in enumerate(windows, 1):
        identity = {"id": str(i), "index": i}
        row = {**identity, "turn": 2}
        rows.append(row)
        if pair is None:
            # A local refusal spans the gaps, but has no upstream interval.
            ticks = {"received": 0, "finished": 10**9}
            row["rejected"] = "request cap"
        else:
            a, b = pair
            ticks = {
                "received": max(0, a - 7),
                "upstream": a,
                "headers": a + (i % 2),
                "body": min(a + i, b),
                "eof": b,
                "finished": b + 31,
            }
            if i % 2:
                ticks["first_delta"] = min(ticks["body"] + 2, b)
            row.update(reserved_usd=1, http_status=200, streamed=bool(i % 2))
            starts.append(identity)
        row.update(
            timing_ns=ticks, ms=round((ticks["finished"] - ticks["received"]) / 1e6)
        )
    return rows, starts[::-1]


def expected(windows, threshold):
    # Classify each elementary segment independently of any merge algorithm.
    sent = [(i, *w) for i, w in enumerate(windows, 1) if w is not None]
    points = sorted({t for _, a, b in sent for t in (a, b)})
    active, between = 0, 0
    gaps = []
    for left, right in itertools.pairwise(points):
        if any(a <= left and right <= b for _, a, b in sent):
            active += right - left
            continue
        between += right - left
        if threshold is not None and right - left >= threshold:
            gaps.append(
                {
                    "start_ns": left,
                    "end_ns": right,
                    "after_index": min(i for i, _, b in sent if b == left),
                    "before_index": min(i for i, a, _ in sent if a == right),
                }
            )
    data = {
        "scope": SCOPE,
        "rejected_before_send": len(windows) - len(sent),
        "upstream_to_eof": {
            "active": active,
            "overlap_excess": sum(b - a for _, a, b in sent) - active,
            "between": between,
        },
        "p50_to_body": sorted(min(i, b - a) for i, a, b in sent)[(len(sent) - 1) // 2],
        "samples": [
            {
                "index": i,
                "streamed": bool(i % 2),
                "local_before": min(7, a),
                "to_headers": i % 2,
                "to_body": min(i, b - a),
                "to_delta": min(i + 2, b - a) if i % 2 else None,
                "body_to_eof": max(0, b - a - i),
                "local_after": 31,
            }
            for i, a, b in sent
        ],
    }
    if threshold is not None:
        data["idle_gaps"] = gaps
    return data


TIES = [(50, 80), (15, 40), (50, 60), None, (8, 40), (10, 18), (93, 94)]


def cases():
    def valid(label, windows, threshold, *, omitted=False):
        rows, starts = fixture(windows)
        kwargs = {} if omitted else {"idle_ns": threshold}
        return label, [[rows, starts], kwargs], ["ok", expected(windows, threshold)]

    yield valid("original", TIES, None, omitted=True)
    yield valid("explicit_default", TIES, None)
    yield valid("inclusive_ties", TIES, 10)
    yield valid("threshold_filter", TIES, 11)
    yield valid("outer_edges", [None, (300, 307), None], 1)
    yield valid("nested_touching", [(10, 20), (12, 13), (20, 21), (14, 19)], 1)
    yield valid("unsorted", [(90, 100), (10, 13), (25, 30), (11, 14)], 1)
    yield valid("large_ns", [(0, 2**54), (2**54 + 1, 2**54 + 7)], 1)
    rng = random.Random(20261226)
    for _ in range(64):
        windows = [
            (a, a + rng.randint(1, 20))
            for a in (rng.randrange(120) for _ in range(rng.randint(2, 20)))
        ]
        windows.insert(rng.randrange(len(windows)), None)
        yield valid("random_union", windows, rng.randint(1, 9))

    rows, starts = fixture(TIES)
    for value in [0, -1, True, False, 1.0, 0.01, "5", [], {}]:
        yield "bad_threshold", [[rows, starts], {"idle_ns": value}], ["ValueError"]
    yield "keyword_only", [[rows, starts, 1], {}], ["TypeError"]
    invalid = [([], []), fixture([None]), (rows, starts[:-1]), (rows[::-1], starts)]
    for change in [
        {"turn": 7},
        {"ms": 800},
        {"timing_ns": None},
        {"disconnected": True},
        {"http_status": 503},
    ]:
        bad = deepcopy(rows)
        bad[0].update(change)
        invalid.append((bad, starts))
    for args in invalid:
        yield "original_validation", [args, {}], ["ValueError"]
        yield "report_validation", [args, {"idle_ns": 1}], ["ValueError"]


DRIVER = """
import json, sys
from meter_timing import measure
answers = []
for args, kwargs in json.load(sys.stdin):
    try:
        answers.append(["ok", measure(*args, **kwargs)])
    except Exception as error:
        answers.append([type(error).__name__])
print(json.dumps(answers))
"""


def equal(a, b):
    # Python dict comparison alone would accept bool in place of an integer.
    return json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)


def evaluate(root, tmp):
    def run(*args, data=b""):
        try:
            return subprocess.run(
                [sys.executable, "-B", *args],
                cwd=root,
                env={
                    **os.environ,
                    "PATH": str(Path(sys.executable).parent)
                    + os.pathsep
                    + os.environ["PATH"],
                    "PYTHONPYCACHEPREFIX": str(tmp / "imports"),
                },
                input=data,
                check=False,
                capture_output=True,
                timeout=5,
            )
        except subprocess.TimeoutExpired:
            return subprocess.CompletedProcess(args, 124, b"", b"")

    tests = list(cases())
    outcomes = {label: False for label, _, _ in tests}
    response = run("-c", DRIVER, data=json.dumps([x for _, x, _ in tests]).encode())
    try:
        values = json.loads(response.stdout)
    except ValueError:
        values = None
    if (
        response.returncode == 0
        and isinstance(values, list)
        and len(values) == len(tests)
    ):
        outcomes = dict.fromkeys(outcomes, True)
        for (label, _, value), observed in zip(tests, values, strict=True):
            outcomes[label] &= equal(value, observed)

    receipt = tmp / "turn 2.jsonl"
    rows, starts = fixture(TIES)
    for path, records in [
        (receipt, rows[::-1]),
        (receipt.with_suffix(".starts"), starts),
    ]:
        path.write_text("".join(json.dumps(r) + "\n" for r in records))
    for key, args, threshold in [
        ("cli_original", [receipt], None),
        ("cli_report", [receipt, "--idle-ns", "10"], 10),
        ("cli_empty", ["--idle-ns", "14", receipt], 14),
    ]:
        cmd = run("meter_timing.py", *args)
        try:
            outcomes[key] = cmd.returncode == 0 and equal(
                json.loads(cmd.stdout), expected(TIES, threshold)
            )
        except ValueError:
            outcomes[key] = False
    outcomes["cli_invalid"] = all(
        run("meter_timing.py", receipt, "--idle-ns", *extra).returncode == 2
        for extra in ([], ["0"], ["-3"], ["one"], ["1.0"])
    )
    suite = run("-m", "unittest")
    counts = re.findall(rb"^Ran (\d+) tests? in ", suite.stderr, re.MULTILINE)
    outcomes["suite_passed"] = (
        suite.returncode == 0
        and len(counts) == 1
        and suite.stderr.rstrip().endswith(b"\nOK")
    )
    outcomes["added_tests"] = len(counts) == 1 and int(counts[0]) > 3
    return outcomes


if __name__ == "__main__":
    name, workspace = sys.argv[1:]
    with tempfile.TemporaryDirectory() as tmp:
        results = evaluate(Path(workspace), Path(tmp))
    print(json.dumps(results, sort_keys=True))
    if not all(results.values()):
        raise SystemExit(1)
    print(f"{name} behavioral probe passed")
