"""Recount literal D12 window examples offline, without running submitted commands."""

import argparse
import ast
import re
from dataclasses import replace
from pathlib import Path

from action_trace import EDITS, executions, load
from benchmark_delivery import collect, digest
from exercises import save, sha
from response_rounds import matched
from score import calls_in_order


def example(cmd, line=None):
    script = re.fullmatch(r"python3 - <<'PY'\n(.*)\nPY\n?", cmd, re.DOTALL)
    if not script:
        return None
    values = {}
    for node in ast.parse(script[1]).body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            name = ast.unparse(node.targets[0])
            if name in ("events", "windows"):
                values.pop(name, None)
                if isinstance(node.value, ast.List):
                    values[name] = ast.literal_eval(node.value)
        if not isinstance(node, ast.Assert) or (
            line is not None and line != node.lineno
        ):
            continue
        test = node.test
        if not (
            isinstance(test, ast.Compare)
            and all(isinstance(op, ast.Eq) for op in test.ops)
            and ast.unparse(test.left) == "run(events, windows)"
            and isinstance(test.comparators[-1], ast.List)
            and set(values) == {"events", "windows"}
        ):
            continue
        events, windows = values["events"], values["windows"]
        expected = ast.literal_eval(test.comparators[-1])
        if (
            not all(type(i) is int for i in events + expected)
            or not all(
                type(w) is tuple and len(w) == 2 and all(type(n) is int for n in w)
                for w in windows
            )
            or len(expected) != len(windows)
        ):
            raise ValueError("invalid literal example")
        return (events, windows), expected
    return None


def mistakes(rounds):
    actions = [
        replace(a, start=i, end=i)
        for i, (_, _, batch) in enumerate(rounds, 1)
        for a in batch
    ]
    runs = executions(actions)
    for c in runs:
        trace = re.search(
            r'File "<stdin>", line (\d+), in <module>\nAssertionError\s*$',
            c.stdout + c.stderr,
        )
        if c.exit_code != 1 or not trace:
            continue
        if not c.complete_output or c.interactive:
            raise ValueError("ambiguous failure")
        found = example(c.command, int(trace[1]))
        if not found:
            raise ValueError("unmatched assertion")
        inputs, old = found
        events, windows = inputs
        actual = [sum(start <= t < end for t in events) for start, end in windows]
        if old == actual:
            raise ValueError("expectation correct, inspect implementation")
        rerun = next(
            (
                r
                for r in runs
                if r.start > c.end
                and r.exit_code == 0
                and r.complete_output
                and not r.tool_error
                and not r.interactive
                and example(r.command) == (inputs, actual)
            ),
            None,
        )
        if not rerun:
            raise ValueError("missing corrected check")

        def request(run):
            row = rounds[run.start - 1][1]
            return {
                "request": run.start,
                "command": digest(run.command),
                "output_tokens": row["usage"]["output_tokens"],
                "estimated_usd": row["estimated_usd"],
            }

        yield {
            "first": request(c),
            "corrected": request(rerun),
            "intervening_edit_tools": sum(
                c.start <= a.start <= rerun.start and a.tool in EDITS for a in actions
            ),
            "windows": len(windows),
            "changed_counts": [
                [i, before, after]
                for i, (before, after) in enumerate(zip(old, actual, strict=True))
                if before != after
            ],
        }


def summarize(root, registration, probes, index):
    rows = []
    for row, _, _ in collect(root, registration, probes, index):
        task, rep, client = row["order"]
        if task != "D12":
            continue
        folder = root / f"{task}-{rep}-{client}"
        calls = calls_in_order(folder / "meter/turn-1.jsonl")
        rounds = list(matched(calls, load(folder, client, 1)))
        rows.append(
            {
                "order": row["order"],
                "result": row["result"],
                "requests": len(rounds),
                "corrections": list(mistakes(rounds)),
            }
        )
    return {
        "scope": "D12 diagnostic only. Literal half-open counts at a recorded assertion failure, followed by a successful corrected check on identical literal inputs. Counts are zero-indexed. Request costs include other decisions and cannot be subtracted from the campaign. No scores.",
        "analysis": sha(Path(__file__)),
        "registration": sha(registration),
        "rows": rows,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "registration", "probes", "index", "output"):
        cli.add_argument(arg, type=Path)
    opts = vars(cli.parse_args())
    out = opts.pop("output")
    if out.exists():
        cli.error("use a new output file")
    save(out, summarize(**opts))
