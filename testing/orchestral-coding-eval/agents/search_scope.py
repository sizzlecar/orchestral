"""Compare public search windows against submitted changes. No attribution or scoring."""

import argparse
import itertools
import json
from collections import Counter, defaultdict
from pathlib import Path

import a_source_ranges as source
import search_lines
from exercises import save, sha
from response_rounds import EDITS, read
from session import checked_blob, retained_outputs


def a_targets(opts):
    plan, swaps = read(opts.original), read(opts.receipt)
    doc = read(source.CATALOG)
    if sha(source.CATALOG) != plan["catalog"] or doc["base_commit"] != plan["base"]:
        raise ValueError("different catalog")
    tasks = {t["id"]: source.seeded(t, plan["base"]) for t in doc["tasks"]}
    pinned = {r["key"]: r for r in read(opts.index).values()}
    for entry in plan["order"]:
        name, rep, arm = entry
        if arm != "orch":
            continue
        item = pinned[f"{name}-{rep}-{arm}"]
        replaced = entry in swaps["order"]
        folder = source.ledger.attempt_dir(
            opts.output if replaced else opts.root,
            swaps["isolated"] if replaced else plan,
            (name, 1 if replaced else rep, arm),
        )
        patch = folder / "changes.patch"
        if sha(patch) != item["patch"]:
            raise ValueError("different patch")
        touched = source.footprint(tasks[name], patch.read_text())
        yield "A", name, len(item["turns"]), {p for p, _ in touched}, touched


def d_targets(opts, archived):
    pinned = {r["key"]: r for r in read(opts.d_index).values()}
    for row in read(opts.collection)["rows"]:
        if row["order"][2] != "orch":
            continue
        key = "-".join(map(str, row["order"]))
        (folder,) = [
            p / key
            for p in (opts.public, opts.public.with_name(opts.public.name + "-suffix"))
            if (p / key).is_dir()
        ]
        folder = folder.resolve(strict=True)
        item = pinned[key]
        n = row["turns"]
        if item["result"] != row["result"] or len(item["turns"]) != n:
            raise ValueError("different D result")
        for i, turn in enumerate(item["turns"], 1):
            if sha(folder / "meter" / f"turn-{i}.session") != turn["session"]:
                raise ValueError("different journal receipt")
            (journal,) = (folder / f"turn-{i}" / "sessions").rglob("session-*.json")
            proof = read(folder / "meter" / f"turn-{i}.session")
            if sha(journal) != proof["journal_sha256"]:
                raise ValueError("different D journal")
            rows = read(journal)
            # Later snapshots contain the earlier turns. Use each run once.
            runs = [
                x["run_id"]
                for x in rows
                if x["payload"]["type"] == "run_input_committed"
            ]
            if len(runs) != i or len(set(runs)) != i:
                raise ValueError("ambiguous journal snapshot")
            run = runs[-1]
            for row_event in rows:
                if row_event["run_id"] != run:
                    continue
                payload = row_event["payload"]
                for part, (digest, size) in retained_outputs(payload):
                    (call,) = [
                        a
                        for a in payload["assistant"]["content"]
                        if a.get("call_id") == part["call_id"]
                    ]
                    if call["name"] == "text_search":
                        raw = checked_blob(
                            folder / "meter" / "artifacts" / digest, digest, size
                        )
                        archived.append((json.loads(raw), part["result"]["summary"]))
        delta = folder / f"turn-{n}" / "delta.json"
        if sha(delta) != item["turns"][-1]["delta"]:
            raise ValueError("different D delta")
        yield "D", row["order"][0], n, set(read(delta)), set()


def hits(page):
    if "file_columns" in page or "line_columns" in page:
        raise ValueError("expected frozen public results")
    if "match_columns" in page:
        return search_lines.fixture(page)["hits"]
    return page["matches"]


def inspect(page, paths):
    items = hits(page)
    files = {v["path"] for v in items}
    direct, context, seen = set(), set(), set()
    counts = Counter(
        pages=1,
        payload_bytes=len(search_lines.wire(page)),
        hits=len(items),
        paths=len(files),
        changed_paths=len(files & paths),
        contains_changed_path=int(bool(files & paths)),
    )
    for hit in items:
        path, number = hit["path"], hit["line_number"]
        if hit.get("preview_truncated"):
            raise ValueError("cannot compare clipped preview")
        before = hit.get("context_before", [])
        for i, text in enumerate(
            before + [hit["preview"]] + hit.get("context_after", []),
            number - len(before),
        ):
            if i < 1:
                raise ValueError("invalid source line")
            size = len(text.encode())
            counts["preview_bytes" if i == number else "context_bytes"] += size
            counts["line_instances"] += 1
            if (path, i, text) in seen:
                counts["duplicate_bytes"] += size
            seen.add((path, i, text))
            (direct if i == number else context).add((path, i - 1))
    return counts, direct, context


def before_edit(actions):
    if any(a.start > b.start for a, b in itertools.pairwise(actions)):
        raise ValueError("unordered actions")
    cutoff = next((a.start for a in actions if a.tool in EDITS), None)
    return sum(1 for a in actions if cutoff is None or a.start < cutoff)


def verify_preview(page, old, new):
    expected = defaultdict(list)
    for hit in page["matches"]:
        expected[hit["path"]].append(hit["line_number"])
    header, *rows = new.split("\n")
    if (
        len(new) > 512
        or page["count"] != len(page["matches"])
        or not header.startswith(
            f"Stored {page['completeness']} search page. {page['count']} hits in {len(expected)} files."
        )
        or not rows
    ):
        raise ValueError("missing search sample")
    found = set()
    for row in rows:
        path, first, count = json.loads(row)
        if (
            type(first) is not int
            or type(count) is not int
            or path not in expected
            or path in found
            or (first, count) != (min(expected[path]), len(expected[path]))
        ):
            raise ValueError("incorrect search location")
        found.add(path)
    # Require a full JSON path property in the original generic prefix.
    original = sum(
        '"path":' + json.dumps(p, ensure_ascii=False) in old for p in expected
    )
    return Counter(
        pages=1,
        files=len(expected),
        old_paths=original,
        new_locations=len(found),
        old_chars=len(old),
        new_chars=len(new),
    )


def analyze(opts):
    pages = iter(search_lines.pages(opts))
    by_panel = {k: defaultdict(Counter) for k in ["A", "D"]}
    archived = []
    materialized = []
    for panel, name, turns, paths, touched in (
        *a_targets(opts),
        *d_targets(opts, archived),
    ):
        buckets = by_panel[panel]
        counts = buckets["attempts"]
        counts.update(total=1, turns=turns, with_changes=int(bool(paths)))
        edited = False
        direct, context = set(), set()
        for _ in range(turns):
            group, task, actions = next(pages)
            if (group, task) != (panel, name):
                raise ValueError("misaligned turn")
            prior = before_edit(actions) if not edited else 0
            edited |= any(a.tool in EDITS for a in actions)
            for idx, a in enumerate(actions):
                if a.tool != "text_search":
                    continue
                if a.error:
                    counts["errors"] += 1
                    continue
                c, d, h = inspect(a.result, paths)
                stored = "count" in a.result
                if stored:
                    materialized.append(a.result)
                    buckets["stored"].update(c)
                wide = c["paths"] >= 8
                buckets["all"].update(c)
                if wide:
                    buckets["wide"].update(c)
                    if a.args.get("context", 0):
                        buckets["wide_with_context"].update(c)
                        if not stored:
                            buckets["wide_inline_with_context"].update(c)
                        if paths:
                            buckets["wide_with_context_in_changed_attempts"].update(c)
                if idx < prior:
                    buckets["pre_edit"].update(c)
                    direct.update(d)
                    context.update(h)
        if panel == "A":
            counts.update(
                edited_lines=len(touched),
                direct_lines=len(direct & touched),
                context_only_lines=len((context - direct) & touched),
                direct_attempts=int(bool(direct & touched)),
                context_only_attempts=int(bool((context - direct) & touched)),
            )
    if next(pages, None) or any(
        g["attempts"]["total"] != 100 for g in by_panel.values()
    ):
        raise ValueError("incomplete panel")
    if materialized != [page for page, _ in archived]:
        raise ValueError("unaccounted stored results")
    summaries = search_lines.replay_inputs([{"stored": page} for page in materialized])
    for (page, old), new in zip(archived, summaries, strict=True):
        by_panel["D"]["preview_replay"].update(verify_preview(page, old, new))
    return {
        "scope": "Frozen public Orch calls, including materialized artifacts. Wide means at least eight distinct returned paths. Compare paths to the final recorded delta, including new and deleted files. A line positions only before the first dedicated edit batch, zero-based originals with adjacent lines for insertions. Context-only excludes other search hits, not reads. UTF-8 text bytes exclude separators. No claim that lines were necessary, used or replaceable.",
        "projection": sha(search_lines.SOURCE),
        "test": sha(search_lines.SOURCE.with_suffix("") / "tests.rs"),
        "driver": sha(Path(__file__)),
        "source": sha(Path(source.__file__)),
        "sessions": sha(Path(search_lines.__file__)),
        "a_index": sha(opts.index),
        "d_index": sha(opts.d_index),
        "panel": sha(opts.panel),
        "collection": sha(opts.collection),
        "totals": by_panel,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for field in [
        "root",
        "original",
        "output",
        "receipt",
        "index",
        "panel",
        "mix",
        "waits",
        "public",
        "collection",
        "d_index",
        "dest",
    ]:
        parser.add_argument(field, type=Path)
    opts = parser.parse_args()
    if opts.dest.exists():
        parser.error("expected a new report path")
    save(opts.dest, analyze(opts))
