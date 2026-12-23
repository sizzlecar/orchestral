"""Public A. Locate verbatim source windows before the first edit, including shell output."""

import argparse
import hashlib
import re
import subprocess
from collections import Counter
from pathlib import Path

import a_argument_costs as ledger
from a_input_sources import family
from exercises import save, sha
from response_rounds import matched, read

BOUNDARY = "\n#[cfg(test)]\nmod tests {"
CATALOG = Path(__file__).resolve().parents[1] / "tasks.json"
WIDTH = 5


def seeded(task, base):
    sources = {}
    for change in task["mutations"]:
        name = change["path"]
        if name not in sources:
            sources[name] = subprocess.check_output(
                ["git", "show", f"{base}:{name}"], cwd=CATALOG.parent
            ).decode()
        code, sep, tests = sources[name].partition(BOUNDARY)
        if code.count(change["before"]) != 1:
            raise ValueError("cannot seed source")
        sources[name] = code.replace(change["before"], change["after"]) + sep + tests
    return sources


def blob(text):
    data = text.encode()
    return hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()


def footprint(sources, patch):
    """Replay unified hunks in memory. Use old line numbers for changed regions."""
    touched = set()
    processed = set()
    for part in patch.split("diff --git "):
        if not part:
            continue
        header, index, old, new, *lines = part.splitlines(keepends=True)
        name = old.removeprefix("--- a/").rstrip("\n")
        if (
            name not in sources
            or name in processed
            or header != f"a/{name} b/{name}\n"
            or new != f"+++ b/{name}\n"
            or old != f"--- a/{name}\n"
        ):
            raise ValueError("unexpected patch file")
        processed.add(name)
        ids = re.fullmatch(
            r"index ([a-f0-9]{7,40})\.\.([a-f0-9]{7,40}) 100644\n", index
        )
        if not ids or not blob(sources[name]).startswith(ids[1]):
            raise ValueError("wrong input blob")
        original = sources[name].splitlines(keepends=True)
        out = []
        pos = cursor = 0
        while pos < len(lines):
            h = re.fullmatch(
                r"@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@.*\n", lines[pos]
            )
            if not h:
                raise ValueError("unexpected hunk header")
            old_start, old_len, new_start, new_len = map(int, h.groups("1"))
            start = old_start - int(old_len > 0)
            if not cursor <= start <= len(original):
                raise ValueError("overlapping patch")
            out.extend(original[cursor:start])
            cursor = start
            before = len(out)
            if before != new_start - int(new_len > 0):
                raise ValueError("wrong target offset")
            pos += 1
            deletion = False
            while pos < len(lines) and not lines[pos].startswith("@@"):
                line = lines[pos]
                pos += 1
                if line[0] not in " +-":
                    raise ValueError("unsupported patch line")
                if line[0] != "+":
                    if cursor >= len(original) or line[1:] != original[cursor]:
                        raise ValueError("wrong patch context")
                    deletion = line[0] == "-"
                    if deletion:
                        touched.add((name, cursor))
                    cursor += 1
                elif not deletion:
                    # Insertion only. Use the next original line, or the last at EOF.
                    touched.add((name, min(cursor, len(original) - 1)))
                if line[0] != "-":
                    out.append(line[1:])
            if (cursor - start, len(out) - before) != (old_len, new_len):
                raise ValueError("wrong hunk length")
        out.extend(original[cursor:])
        if not blob("".join(out)).startswith(ids[2]):
            raise ValueError("wrong output blob")
    return touched


def windows(lines):
    for i in range(len(lines) - WIDTH + 1):
        yield i, tuple(lines[i : i + WIDTH])


def catalog(sources):
    lookup = {}
    tests = set()
    for path, text in sources.items():
        lines = text.splitlines()
        code, sep, _ = text.partition(BOUNDARY)
        if sep:
            tests.update((path, k) for k in range(len(code.splitlines()), len(lines)))
        for i, key in windows(lines):
            lookup[key] = None if key in lookup else (path, i)
    return lookup, tests


def observed(lookup, body):
    result = set()
    for _, key in windows(body.splitlines()):
        loc = lookup.get(key)
        if loc is not None:
            name, i = loc
            result.update((name, j) for j in range(i, i + WIDTH))
    return result


def returned(action, client):
    data = action.result
    if action.tool == "read" and client == "opencode":
        # Keep line gaps and other output as barriers.
        return re.sub(r"^\d+: ", "", data.get("output") or "", flags=re.MULTILINE)
    if action.tool == "read" and client == "pi":
        return "\n<break>\n".join(
            x["text"] for x in data.get("content", []) if x["type"] == "text"
        )
    if action.tool in {"file_read", "artifact_read"}:
        return data.get("content") or ""
    if action.tool in {"exec_command", "write_stdin"}:
        return data.get("stdout") or ""
    if action.tool == "bash":
        return data.get("output") or ""
    return ""


def inspect(client, turns, lookup, tests, touched):
    seen = set()
    counts = Counter()
    edits = False
    for rows, actions in turns:
        for phase, _, batch in matched(rows, actions):
            if phase == "with_edit":
                edits = True
                break
            for action in batch:
                data = returned(action, client)
                if not data:
                    continue
                hits = observed(lookup, data)
                group = family(action)
                if group.startswith("shell_") and group != "shell_sed":
                    group = "other_shell"
                counts[group] += len(hits)
                seen.update(hits)
        if edits:
            break
    facts = {
        "observed": len(seen),
        "tests": len(seen & tests),
        "edited": len(touched),
        "edited_observed": len(touched & seen),
        "with_patch": int(bool(touched)),
        "edit_proposed": int(edits),
        "all_edited_observed": int(bool(touched) and touched <= seen),
    }
    if touched:
        for radius in (20, 50, 100):
            nearby = {
                (p, k) for p, i in touched for k in range(i - radius, i + radius + 1)
            }
            facts[f"production_outside_{radius}"] = len(seen - tests - nearby)
    return facts, counts


def analyze(opts):
    plan, _, _, attempts = ledger.admitted(opts)
    doc = read(CATALOG)
    if sha(CATALOG) != plan["catalog"] or doc["base_commit"] != plan["base"]:
        raise ValueError("different public suite")
    tasks = {task["id"]: seeded(task, plan["base"]) for task in doc["tasks"]}
    indices = {k: catalog(s) for k, s in tasks.items()}
    pinned = {r["key"]: r for r in read(opts.index).values()}
    swaps = read(opts.receipt)
    events = iter(attempts)
    rows = []
    stats = {k: Counter() for k in plan["clients"]}
    calls = {k: Counter() for k in plan["clients"]}
    for entry in plan["order"]:
        task, rep, arm = entry
        item = pinned.pop(f"{task}-{rep}-{arm}")
        swapped = entry in swaps["order"]
        base = opts.output if swapped else opts.root
        folder = ledger.attempt_dir(
            base,
            swaps["isolated"] if swapped else plan,
            (task, 1 if swapped else rep, arm),
        )
        patch = folder / "changes.patch"
        if item["patch"] != sha(patch):
            raise ValueError("patch digest mismatch")
        touched = footprint(tasks[task], patch.read_text())
        turns = []
        for _ in item["turns"]:
            key, client, replaced, records, actions = next(events)
            if (key, client, replaced) != (task, arm, swapped):
                raise ValueError("wrong turn")
            turns.append((records, actions))
        facts, counts = inspect(arm, turns, *indices[task], touched)
        rows.append({"order": entry, **facts, "by_call": counts})
        stats[arm].update(facts)
        calls[arm].update(counts)
    if pinned or next(events, None) or len(rows) != 300:
        raise ValueError("different panel")
    return {
        "scope": "Public A. Complete verbatim windows unique within seeded task files, not the repository. Before first dedicated edit proposal, across turns. Union per attempt, by_call unions per tool call only. Excludes search snippets and other files. Output is an observation, not proof of model attention, waste or required reading. Distances in original lines from submitted changes, insertions use adjacent line. No scoring.",
        "width": WIDTH,
        "catalog": sha(CATALOG),
        "index": sha(opts.index),
        "driver": sha(Path(__file__)),
        "ledger": sha(Path(ledger.__file__)),
        "mix": sha(opts.mix),
        "stats": stats,
        "calls": calls,
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in (
        "root",
        "original",
        "output",
        "receipt",
        "index",
        "panel",
        "mix",
        "waits",
        "report",
    ):
        parser.add_argument(key, type=Path)
    opts = parser.parse_args()
    if opts.report.exists():
        parser.error("new output required")
    save(opts.report, analyze(opts))
