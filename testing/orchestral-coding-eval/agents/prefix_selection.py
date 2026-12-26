"""Check matched follow-up projection measurements, independent of live delivery."""

import itertools
import statistics
import sys
from pathlib import Path

from exercises import save, sha

ORDER = ("baseline", "next", "next", "baseline")
REVISIONS = {
    "baseline": "8d5723c55f856666db6c278996ddfd56844a1f06",
    "next": "969e90d3fe8b2b8f330a36cde5b118a3d5207a17",
}
TEST = "session_context::observed_prefix::follow_up::measure_follow_up_selection"


def parse(lines):
    rows = {}
    for line in lines:
        if not line.startswith("FOLLOW_UP "):
            continue
        _, count, valid, iteration, estimates, bounds, nanos, signature = line.split()
        key = int(count), valid, int(iteration)
        if (
            key in rows
            or int(bounds) != 1
            or int(nanos) <= 0
            or len(bytes.fromhex(signature)) != 32
        ):
            raise ValueError("duplicate or inconsistent projection")
        rows[key] = {
            "estimates": int(estimates),
            "hard_counts": int(bounds),
            "ns": int(nanos),
            "digest": signature,
        }
    if rows.keys() != set(itertools.product((20, 80), ("true", "false"), range(1, 6))):
        raise ValueError("missing or extra projections")
    return rows


def compare(passes):
    if len(passes) != len(ORDER):
        raise ValueError("need both rotations")
    result = []
    for count, flag in itertools.product((20, 80), ("true", "false")):
        groups = {"baseline": [], "next": []}
        fingerprints = set()
        for version, batch in zip(ORDER, passes, strict=True):
            for index in range(1, 6):
                row = batch[count, flag, index]
                fingerprints.add(row["digest"])
                groups[version].append(row)
        if len(fingerprints) != 1:
            raise ValueError("projection, budget or provenance changed")
        record = {
            "tool_exchanges": count,
            "anchor": flag == "true",
            "projection": fingerprints.pop(),
        }
        for version, rows in groups.items():
            [estimates] = {r["estimates"] for r in rows}
            times = [r["ns"] for r in rows]
            record[version] = {
                "estimates": estimates,
                "hard_counts": 1,
                "ns": times,
                "median_ns": statistics.median(times),
            }
        record["median_ratio"] = (
            record["next"]["median_ns"] / record["baseline"]["median_ns"]
        )
        result.append(record)
    return result


def report(root):
    logs = [root / f"prefix-{n}.log" for n in range(1, 5)]
    return {
        "scope": "Offline unoptimized test binaries, synthetic hot lookup and missing checkpoint. No user task, provider or release-speed credit. Other workloads overlapped. Each block excludes one warm-up.",
        "fingerprint": "Messages, included/deferred ranges, input counts and estimate, budget, cursor, configuration.",
        "revisions": REVISIONS,
        "driver": sha(Path(__file__)),
        "order": ORDER,
        "test": TEST,
        "log_sha256": [sha(p) for p in logs],
        "binaries": {v: sha(root / f"prefix-{v}") for v in REVISIONS},
        "results": compare([parse(p.read_text().splitlines()) for p in logs]),
    }


if __name__ == "__main__":
    folder, destination = map(Path, sys.argv[1:])
    if destination.exists():
        raise FileExistsError(destination)
    save(destination, report(folder))
