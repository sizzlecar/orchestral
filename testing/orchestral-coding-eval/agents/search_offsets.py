"""Compare two Rust search projections on retained public tool results."""

import argparse
import hashlib
import os
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

from a_replacement import attempt_dir
from action_trace import load
from exercises import HERE, save, sha
from response_rounds import read
from search_lines import REPLAY, fixture, restore, wire

REPORTS = HERE.parent / "reports"
REGISTRATIONS = {
    "a2": "2026-12-24-a-9fbdcf6-registered.json",
    "coding": "2026-12-24-foreground-coding-registered.json",
    "resume": "2026-12-24-resume-registered.json",
}


def observations(options):
    stops = read(REPORTS / "2026-12-24-development-interruption.json")
    for key, registration in REGISTRATIONS.items():
        root = getattr(options, key)
        plan = read(REPORTS / registration)
        if read(root / "plan.json") != plan:
            raise ValueError("changed rotation")
        order = plan["order"]
        if key in stops:
            order = order[: -len(stops[key]["recovery_order"])]
        for i, entry in enumerate(order):
            if entry[2] != "orch":
                continue
            d = attempt_dir(root, plan, entry)
            if key in stops and sha(d / "result.json") != stops[key]["results"][i]:
                raise ValueError("changed result")
            for turn in range(1, len(read(d / "result.json")["turns"]) + 1):
                yield key, load(d, "orch", turn)
    for r in read(REPORTS / "2026-12-23-d-collection.json")["rows"]:
        if r["order"][2] != "orch":
            continue
        d = options.public / "-".join(map(str, r["order"]))
        if not d.exists():
            d = options.public.with_name(options.public.name + "-suffix") / d.name
        if sha(d / "result.json") != r["result"]:
            raise ValueError("changed public result")
        for turn in range(1, r["turns"] + 1):
            yield "d", load(d, "orch", turn)


def unpack(page):
    # Older journals retain ordered per-file hints without per-row assignment.
    # Keep that list opaque and compare at the same granularity.
    page = page.copy()
    fields = page.pop("file_columns", None)
    if fields is not None and fields not in (
        ["path", "rows"],
        ["path", "rows", "nearby_tests"],
    ):
        raise ValueError("unknown file fields")
    groups = []
    hints = []
    for item in page["matches"]:
        group = dict(zip(fields, item, strict=True)) if fields else item.copy()
        hints.append(group.pop("nearby_tests", []))
        groups.append(group)
    page["matches"] = groups
    case = restore(page) if "line_columns" in page else fixture(page)
    # Supply hints in original file order solely for re-projecting the list.
    pos = 0
    for group, tests in zip(groups, hints, strict=True):
        count = (
            len(group["rows"])
            if "rows" in group
            else sum(len(line) == 3 for line in group["lines"])
        )
        if len(tests) > count:
            raise ValueError("too many hints")
        for i, hint in enumerate(tests):
            case["hits"][pos + i]["nearby_test"] = hint
        pos += count
    return case


def project(binary, cases):
    with tempfile.TemporaryDirectory(prefix="offset-replay-") as tmp:
        root = Path(tmp)
        (root / "input.json").write_bytes(wire(cases))
        proc = subprocess.run(
            [binary.resolve(), REPLAY, "--exact", "--ignored"],
            env={**os.environ, "ORCH_EVAL_SEARCH_DIR": tmp},
            capture_output=True,
            text=True,
            check=True,
            timeout=120,
        )
        if f"test {REPLAY} ... ok" not in proc.stdout.splitlines():
            raise ValueError("missing search replay")
        return read(root / "output.json")


def main(opts):
    totals = {k: Counter() for k in [*REGISTRATIONS, "d"]}
    rows = []
    for key, actions in observations(opts):
        for a in actions:
            if a.tool != "text_search":
                continue
            if a.error or "match_columns" not in a.result:
                totals[key]["errors" if a.error else "ungrouped"] += 1
                continue
            rows.append((key, unpack(a.result)))
    inputs = [case for _, case in rows]
    before = project(opts.before, inputs)
    after = project(opts.after, inputs)
    if opts.tokens:
        import tiktoken

        enc = tiktoken.get_encoding("o200k_base")
    for (key, case), old, new in zip(rows, before, after, strict=True):
        if unpack(old) != case or unpack(new) != case:
            raise ValueError("non-reversible projection")
        a, b = wire(old), wire(new)
        counts = totals[key]
        counts.update(
            pages=1,
            hits=len(case["hits"]),
            before_bytes=len(a),
            after_bytes=len(b),
            changed=int(a != b),
            larger=int(len(b) > len(a)),
        )
        if opts.tokens:
            x, y = [len(enc.encode_ordinary(v.decode())) for v in (a, b)]
            counts.update(before_tokens=x, after_tokens=y, more_tokens=int(y > x))
    save(
        opts.output,
        {
            "scope": "Grouped public text search pages only. Reconstructed hint order by file, not original row assignment. Local compact JSON, no model call, task or cost credit.",
            "encoding": "o200k_base" if opts.tokens else None,
            "driver": sha(Path(__file__)),
            "decoder": sha(HERE / "search_lines.py"),
            "before": sha(opts.before),
            "after": sha(opts.after),
            "inputs": hashlib.sha256(wire(inputs)).hexdigest(),
            "totals": totals,
        },
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "after", "a2", "public", "coding", "resume", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--tokens", action="store_true")
    main(parser.parse_args())
