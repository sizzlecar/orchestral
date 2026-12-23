"""Upper bound on affected frozen public observations, never infer discarded text."""

import argparse
import itertools
import re
from collections import Counter
from pathlib import Path

import search_lines
from exercises import save, sha

# Rust char::is_whitespace uses Unicode White_Space. Preserve separators
# and distinguish replacing a decimal word from literal placeholder text.
WORDS = re.compile(
    r"([\t-\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000])"
)


def shape(line):
    fields = WORDS.split(line.removesuffix("\r"))
    return tuple(
        None if word.isascii() and word.isdecimal() else word for word in fields
    )


def possible(text):
    # The actual preview also needs an earlier line, a cut inside this run
    # and sufficient room. A prefix, tail or split stream may disqualify it.
    for key, lines in itertools.groupby(text.split("\n"), shape):
        if None in key and sum(1 for _ in lines) >= 4:
            return True
    return False


def counts(actions):
    result = Counter(turns=1)
    for action in actions:
        if action.tool not in ("exec_command", "write_stdin"):
            continue
        result["observations"] += 1
        data = action.result
        if data.get("exit_code") in (None, 0):
            continue
        result["nonzero"] += 1
        if data.get("truncated") or data.get("dropped_bytes"):
            result["truncated"] += 1
            continue
        texts = [data[s] for s in ("stdout", "stderr")]
        result["intact"] += 1
        result["intact_512_or_more"] += sum(len(t.encode()) for t in texts) >= 512
        result["possible"] += any(possible(t) for t in texts)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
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
        "dest",
    ):
        parser.add_argument(name, type=Path)
    opts = parser.parse_args()
    if opts.dest.exists():
        parser.error("expected new destination")
    totals = {k: Counter() for k in ("A", "D")}
    for label, _, actions in search_lines.pages(opts):
        totals[label].update(counts(actions))
    save(
        opts.dest,
        {
            "scope": "Frozen public Orch tool observations. Counts launches and polls independently. Necessary shape only, ignoring line length, placement and actual summary budget. No inference about truncated observations or task outcomes.",
            "script": sha(Path(__file__)),
            "source": sha(search_lines.SOURCE),
            "sessions": sha(Path(search_lines.__file__)),
            "panel": sha(opts.panel),
            "collection": sha(opts.collection),
            "totals": totals,
        },
    )


if __name__ == "__main__":
    main()
