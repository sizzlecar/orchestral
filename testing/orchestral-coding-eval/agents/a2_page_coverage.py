"""Static sensitivity of pre-edit source coverage to default file-read cuts."""

import argparse
from collections import Counter
from pathlib import Path

from a2_read_choices import (
    PANEL,
    attempt_dir,
    calls_in_order,
    load,
    matched,
    read,
    save,
    sha,
)
from a_input_sources import family
from a_source_ranges import CATALOG, catalog, footprint, observed, returned, seeded

CUTS = (100, 200, 240, 300)


def coverage(client, turns, lookup, touched):
    seen = set()
    reduced = {cap: set() for cap in CUTS}
    counts = Counter(attempts=1, with_patch=int(bool(touched)))
    for phase, _, batch in (
        b for rows, actions in turns for b in matched(rows, actions)
    ):
        if phase == "with_edit":
            break
        for action in batch:
            body = returned(action, client)
            if not body:
                continue
            if family(action) in {"read", "shell_sed"}:
                counts[family(action) + "_bytes"] += len(body.encode())
            hits = observed(lookup, body)
            seen.update(hits)
            if client != "orch":
                continue
            default = action.tool == "file_read" and "limit" not in action.args
            lines = body.splitlines(keepends=True) if default else []
            for cap, kept in reduced.items():
                if len(lines) <= cap:
                    kept.update(hits)
                    continue
                shorter = "".join(lines[:cap])
                counts[f"pages_cut_{cap}"] += 1
                counts[f"bytes_cut_{cap}"] += len(body.encode()) - len(shorter.encode())
                kept.update(observed(lookup, shorter))
    counts["source_lines"] = len(seen)
    counts["covered"] = int(bool(touched) and touched <= seen)
    if client == "orch":
        for cap, kept in reduced.items():
            counts[f"covered_{cap}"] = int(bool(touched) and touched <= kept)
            counts[f"lost_positions_{cap}"] = len((seen - kept) & touched)
    return counts


def analyze(root, index):
    plan = read(root / "plan.json")
    doc = read(CATALOG)
    panel = read(PANEL)
    if (
        sha(root / "plan.json") != panel["registration"]
        or panel["amendment"] is not None
        or sha(CATALOG) != plan["catalog"]
        or doc["base_commit"] != plan["base"]
    ):
        raise ValueError("different rotation")
    sources = {t["id"]: seeded(t, plan["base"]) for t in doc["tasks"]}
    lookups = {k: catalog(v)[0] for k, v in sources.items()}
    items = read(index)
    pinned = {r["key"]: r for r in items.values()}
    if len(pinned) != len(items):
        raise ValueError("duplicate attempt")
    stats = {k: Counter() for k in plan["clients"]}
    for task, n, arm in plan["order"]:
        folder = attempt_dir(root, plan, (task, n, arm))
        item = pinned.pop(f"{task}-{n}-{arm}")
        patch = folder / "changes.patch"
        result = folder / "result.json"
        if (
            sha(patch) != item["patch"]
            or sha(result) != item["source"]
            or len(item["turns"]) != len(read(result)["turns"])
        ):
            raise ValueError("different attempt")
        turns = []
        for i, turn in enumerate(item["turns"], 1):
            meter = f"meter/turn-{i}.jsonl"
            required = {meter, f"turn-{i}/stdout.txt"}
            if arm == "orch":
                (journal,) = (folder / "session-journals").rglob("session-*.json")
                required.add(journal.relative_to(folder).as_posix())
            if any(sha(folder / name) != turn["raw"][name] for name in required):
                raise ValueError("different observations")
            rows = calls_in_order(folder / meter)
            actions = load(folder, arm, i, expand_artifacts=False)
            list(matched(rows, actions))
            turns.append((rows, actions))
        touched = footprint(sources[task], patch.read_text())
        stats[arm].update(coverage(arm, turns, lookups[task], touched))
    if pinned:
        raise ValueError("unexpected attempt")
    return {
        "scope": "A2, before the first dedicated edit batch per attempt. Five-line unique windows in seeded files. No search summaries or expansion of archived results. Cut only implicit Orch file_read pages, holding offsets and later actions fixed, without tail extension. No inference about success or tokens.",
        "driver": sha(Path(__file__)),
        "panel": sha(PANEL),
        "index": sha(index),
        "arms": stats,
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "index", "output"):
        p.add_argument(name, type=Path)
    args = p.parse_args()
    if args.output.exists():
        p.error("use a new output")
    save(args.output, analyze(args.root, args.index))
