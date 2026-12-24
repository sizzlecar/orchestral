"""Check file coverage under byte limits on public searches and a dense file."""

import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path

from exercises import sha, snapshot
from search_coverage import compact, initial_searches, reference, replay
from search_offsets import unpack


def compare(binaries, root, queries, kib, repeats):
    os.environ["ORCH_SEARCH_REPLAY_MAX_BYTES"] = str(kib * 1024)
    views = {}
    timings = {name: [] for name in binaries}
    for i in range(repeats):
        for name in reversed(binaries) if i % 2 else binaries:
            results, duration = replay(binaries[name], root, queries)
            if views.setdefault(name, results) != results:
                raise ValueError("unstable page")
            timings[name].append(duration)
    return views, timings


def metrics(page, truth, target):
    rows = unpack(page)["hits"] if "match_columns" in page else page["matches"]
    keys = {(r["path"], r["line_number"]) for r in rows}
    if len(keys) != len(rows) or not keys <= truth:
        raise ValueError("duplicate or invalid search hits")
    if (keys == truth) != (page["completeness"] == "complete"):
        raise ValueError("wrong completeness")
    paths = {p for p, _ in keys}
    return {
        "lines": len(keys),
        "files": len(paths),
        "target": target in paths,
        "limited": "output_limit" in page.get("partial_reasons", []),
    }


def study(args, tmp):
    root = tmp / "repo"
    registration, target, cases = initial_searches(args, root)
    initial = snapshot(root)
    queries = [a.args for _, a in cases]
    digests = [hashlib.sha256(compact(q)).hexdigest() for q in queries]
    frozen = (
        Path(__file__).resolve().parents[1]
        / "reports"
        / "2026-12-23-search-coverage.json"
    )
    if digests != [r["query"] for r in json.loads(frozen.read_bytes())["records"]]:
        raise ValueError("different query set")
    truths = [reference(root, q) for q in queries]
    binaries = {
        "control": args.control.resolve(),
        "candidate": args.candidate.resolve(),
    }
    rows = []
    for kib in (1024, 512, 32, 16, 8, 6):
        views, _ = compare(binaries, root, queries, kib, 2)
        for index, (old, new, truth) in enumerate(
            zip(*views.values(), truths, strict=True)
        ):
            before = metrics(old, truth, target)
            after = metrics(new, truth, target)
            if before["limited"] != after["limited"] or (
                old != new and (kib >= 512 or not before["limited"])
            ):
                raise ValueError("changed default or unbounded page")
            rows.append(
                {
                    "kib": kib,
                    "query": digests[index],
                    "same": old == new,
                    "control": before,
                    "candidate": after,
                }
            )
    if snapshot(root) != initial:
        raise ValueError("modified search fixture")
    dense = tmp / "dense"
    dense.mkdir()
    (dense / "payload.rs").write_text(("needle " + "a" * 1024 + "\n") * 120)
    query = {"include": "**/*.rs", "pattern": "needle", "limit": 150}
    truth = reference(dense, query)
    views, timings = compare(binaries, dense, [query], 8, 6)
    if views["control"] != views["candidate"]:
        raise ValueError("different dense pages")
    check = metrics(views["control"][0], truth, "payload.rs")
    if not check["limited"] or not check["lines"] or len(truth) != 120:
        raise ValueError("ineffective dense case")
    return {
        "scope": "D09 offline, requests 1-3. Two alternating passes per budget. Dense file is synthetic. Test binaries, no model or task verdict.",
        "registration": registration,
        "driver": sha(Path(__file__)),
        "source_report": sha(frozen),
        "binaries": {k: sha(v) for k, v in binaries.items()},
        "rows": rows,
        "dense": {
            "kib": 8,
            "reference_lines": len(truth),
            "page": check,
            "scan_microseconds": timings,
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("campaign", "registration", "control", "candidate"):
        parser.add_argument(field, type=Path)
    with tempfile.TemporaryDirectory() as tmp:
        print(json.dumps(study(parser.parse_args(), Path(tmp).resolve()), indent=2))
