"""Review interleaved whole-session append measurements. Never time the model."""

import argparse
import json
from pathlib import Path
from statistics import median


def summarize(trial):
    arms = list(trial["binaries"])
    traces = trial["sources"]
    if (
        len(arms) != 2
        or len(set(trial["binaries"].values())) != 2
        or len(set(traces)) != 3
    ):
        raise ValueError("wrong builds or inputs")
    expected = [
        (rep, arm) for rep in range(11) for arm in (arms[::-1] if rep % 2 else arms)
    ]
    if [(r["rep"], r["arm"]) for r in trial["rows"]] != expected:
        raise ValueError("missing, reordered or replaced observation")
    by_arm = {arm: [] for arm in arms}
    for row in trial["rows"]:
        times = row["times_ns"]
        if [len(t) for t in times] != [15, 7, 16] or any(
            type(v) is not int or v <= 0 for t in times for v in t
        ):
            raise ValueError("incomplete stream")
        if row["rep"]:
            by_arm[row["arm"]].append([sum(t) for t in times])
    sums = [[sum(t) for t in values] for values in by_arm.values()]
    baseline, candidate = map(median, sums)
    return {
        "median_ms": [baseline / 1e6, candidate / 1e6],
        "by_stream_median_ms": [
            [median(v) / 1e6 for v in zip(*values, strict=True)]
            for values in by_arm.values()
        ],
        "faster_pairs": sum(b < a for a, b in zip(*sums, strict=True)),
        "improvement": 1 - candidate / baseline,
        "meets_threshold": candidate * 10 <= baseline * 9,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    report = json.loads(parser.parse_args().report.read_bytes())
    for name, sample in report["trials"].items():
        if (
            sample["sources"] != report["trials"]["final"]["sources"]
            or sample["binaries"]["base"]
            != report["trials"]["final"]["binaries"]["base"]
        ):
            raise ValueError("changed inputs or baseline")
        result = summarize(sample)
        if sample["summary"] != result:
            raise ValueError("summary mismatch")
        print(name, result)
