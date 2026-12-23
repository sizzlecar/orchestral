"""Check anonymous public D source citations at the task revision, without scoring claims."""

import argparse
import os
import re
from collections import Counter
from functools import cache
from pathlib import Path

from exercise_receipts import read
from exercises import practice, save, sha

RANGE = r"L?([0-9]+)(?:[-–]L?([0-9]+))?"
SITE = re.compile(
    r"(?P<path>[a-zA-Z0-9_./-]+\.rs)(?::|#)(?P<lines>"
    + RANGE
    + r"(?:,\s*"
    + RANGE
    + r")*)"
)
LINK = re.compile(r"\[([^\]\n]*)\]\(([^)\n]*)\)")
TASKS = ("D01", "D02")


def ranges(site):
    for raw in site["lines"].split(","):
        start, end = re.fullmatch(RANGE, raw.strip()).groups()
        yield int(start), int(end or start)


def plain(line):
    for match in SITE.finditer(line):
        yield match["path"], list(ranges(match)), None


def references(line):
    """An explicit Markdown destination takes precedence over a shortened label."""
    cursor = 0
    for link in LINK.finditer(line):
        yield from plain(line[cursor : link.start()])
        cursor = link.end()
        label, url = link.groups()
        if ".rs" not in url and ".rs" not in label:
            continue
        address = SITE.fullmatch(url)
        text = SITE.search(label)
        if not address and not text:
            continue
        target = address["path"] if address else url
        if text and not (
            target == text["path"]
            or target.endswith("/" + text["path"].removeprefix(".../"))
        ):
            yield None, [], "different_link_path"
            continue
        lines = list(ranges(text or address))
        if address and text:
            targets = list(ranges(address))
            start, end = targets[0]
            if len(lines) > 1 and targets == lines[:1]:
                yield target, lines, "first_span_only"
                continue
            # A link may anchor at the first line or cover all disjoint spans.
            anchored = (
                len(targets) == 1
                and start == lines[0][0]
                and (
                    start == end
                    or (
                        end == lines[-1][1]
                        and all(start <= a <= b <= end for a, b in lines)
                    )
                )
            )
            if targets != lines and not anchored:
                yield None, [], "different_link_range"
                continue
        yield target, lines, None
    yield from plain(line[cursor:])


def locate(path, files, mentioned):
    if path in files:
        return path, "exact"
    suffix = path.removeprefix(".../")
    if suffix.startswith("/") or ".." in suffix.split("/"):
        return None, "unresolved"
    matches = {f for f in files if f.endswith("/" + suffix)}
    if len(matches) == 1:
        return next(iter(matches)), "unique_suffix"
    if len(matches & mentioned) == 1:
        return next(iter(matches & mentioned)), "earlier_path"
    return None, "ambiguous" if matches else "unresolved"


def check(answer, files, length):
    mentioned = set()
    counts = Counter()
    issues = []
    for n, line in enumerate(answer.splitlines(), 1):
        for path, spans, issue in references(line):
            counts["references"] += 1
            if not issue or issue == "first_span_only":
                actual, method = locate(path, files, mentioned)
                if actual is None:
                    issue = method
                else:
                    counts[method] += 1
                    mentioned.add(actual)
                    if any(
                        not 1 <= start <= end <= length(actual) for start, end in spans
                    ):
                        issue = "out_of_bounds"
                    else:
                        counts["in_bounds"] += 1
                        counts["ranges"] += len(spans)
            if issue:
                issues.append({"answer_line": n, "reason": issue})
    return {"observed": counts, "inspect": issues}


def inspect(directory):
    rev = practice.SUITE["revision"]

    def git(*args):
        return practice.git(practice.REPO, *args)

    if git("rev-parse", rev).decode().strip() != rev:
        raise ValueError("revision mismatch")
    files = {
        p.decode()
        for p in git("ls-tree", "-r", "-z", "--name-only", rev).split(b"\0")
        if p.endswith(b".rs")
    }

    @cache
    def length(file):
        # Only names actually present in this tree can reach git.
        return len(git("show", f"{rev}:{file}").splitlines())

    rows = {}
    for file in sorted((directory / "review").glob("*.json")):
        if file.is_symlink():
            raise ValueError("unexpected link")
        packet = read(file)
        name = packet["task"]
        if name not in TASKS:
            continue
        (turn,) = packet["turns"]
        if (
            turn["prompt"] != practice.prompt(practice.TASKS[name], 1)
            or packet["criteria"] != practice.TASKS[name]["criteria"]
        ):
            raise ValueError("unexpected task")
        digest = sha(file)
        if digest in rows:
            raise ValueError("duplicate packet")
        rows[digest] = {
            "task": name,
            "answer": bool(turn["answer"]),
            "write_signals": any(
                turn.get(key)
                for key in (
                    "edit_observations",
                    "workspace_events",
                    "changed_paths",
                    "cumulative_delta",
                )
            ),
            **check(turn["answer"] or "", files, length),
        }
    if Counter(r["task"] for r in rows.values()) != {t: 15 for t in TASKS}:
        raise ValueError("incomplete task group")
    return {
        "scope": "Anonymous D01 and D02. Explicit Rust file and line references only. Suffix matches are provisional. Range validity cannot establish claim accuracy, direction, coverage or compliance.",
        "revision": rev,
        "collector": sha(Path(__file__)),
        "packets": rows,
    }


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("private", type=Path)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    if args.output.exists():
        cli.error("new output required")
    save(args.output, inspect(args.private))
