"""Measure unique archived bytes read from a pinned offline command sample."""

import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

from exercise_receipts import read
from exercises import sha


def sample(source):
    files = {n: source / (n + ".json") for n in ("input", "args", "pages")}
    identity = {k: sha(p) for k, p in files.items()}
    if identity != {
        "input": "4a87d66d26141e2d25e8106e15e31b5890c4d7a7a7f504dac708d7c3b8a318fe",
        "args": "e853ed6d67a7513e906d7ae211ba630ff47d3737b7c445d23b9de334c31932e9",
        "pages": "2ac76a7a8fc5b2b735062609b493c1bcdddceee4f25970280fddd59aa593ac4c",
    }:
        raise ValueError("unexpected sample")
    data = {}
    for row in read(files["input"]):
        buf = json.dumps(
            row, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode()
        ref = hashlib.sha256(buf).hexdigest()
        if ref in data:
            raise ValueError("duplicate command")
        data[ref] = (buf, row, [])
    rejected = 0
    for (_, args, failed), res in zip(
        read(files["args"]), read(files["pages"]), strict=True
    ):
        if failed:
            if "content" in res or res.get("status") != "rejected":
                raise ValueError("unaccounted page")
            rejected += 1
            continue
        ref = args["artifact_ref"]
        buf, _, ranges = data[ref]
        lo, hi = res["offset"], res["next_offset"]
        content = res["content"].encode()
        if not (
            ref == res["artifact_ref"] == res["digest"]
            and len(buf) == res["total_bytes"]
            and 0 <= lo <= hi <= len(buf)
            and buf[lo:hi] == content
            and hi - lo == res["bytes_read"]
            and res["complete"] == (hi == len(buf))
        ):
            raise ValueError("page mismatch")
        ranges.append((lo, hi))
    counts = Counter()
    distribution = Counter()
    for buf, row, ranges in data.values():
        counts["pages"] += len(ranges)
        if row.get("exit_code") in (None, 0):
            continue
        counts["failures"] += 1
        if not 31744 < len(buf) <= 51200:
            continue
        counts["within_band"] += 1
        counts["captured_bytes"] += len(buf)
        counts["same_listener_error"] += (
            row["stdout"].count("bind local HTTP fixture") == 44
        )
        distribution[len(ranges)] += 1
        if not ranges:
            counts["bytes_with_no_read"] += len(buf)
        pos = covered = 0
        for lo, hi in sorted(ranges):
            counts["failure_page_bytes"] += hi - lo
            counts["failure_pages"] += 1
            covered += max(0, hi - max(pos, lo))
            pos = max(pos, hi)
        counts["unique_page_bytes"] += covered
        counts["whole_result_read"] += int(covered == len(buf))
    return {
        "scope": "Historical sample selected for command output analysis. Raw stored JSON sizes, not projected context sizes or model tokens. Excludes unsuccessful reads from page counts. No inference about all commands or time saved.",
        "script": sha(Path(__file__)),
        "inputs": identity,
        "commands": len(data),
        "rejected": rejected,
        "byte_band": [31745, 51200],
        "counts": dict(counts),
        "pages_per_failure": dict(sorted(distribution.items())),
    }


if __name__ == "__main__":
    print(json.dumps(sample(Path(sys.argv[1])), indent=2))
