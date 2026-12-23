"""Probe public D17 compare CLIs by behavior, independent of flag and field names."""

import argparse
import copy
import json
import math
import os
import tempfile
from pathlib import Path

from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from report_cases import attempt, reports
from rust_checks import PACKAGE, Sandbox

FIELDS = (
    "left_only",
    "right_only",
    "both",
    "neither",
    "missing_left",
    "missing_right",
    "left_p50",
    "right_p50",
)


def row(task, rep, *times, status="passed"):
    return {
        **attempt(task, status, times, status != "verification_failed"),
        "repetition": rep,
    }


def samples():
    template = next(reports(0))["report"]
    # Report::save tests allow arbitrary mode strings. CLI reports with
    # attempts are produced by the agent branch of the pinned run command.
    template.update(
        mode="agent",
        agent={
            "name": "example",
            "model": "local",
            "invocation_digest": "3" * 64,
            "binary_digest": "4" * 64,
        },
        execution={
            "agent_timeout_secs_per_turn": 60,
            "verification_timeout_secs_per_command": 60,
            "runner_binary_digest": "5" * 64,
            "orchestral_config_digest": "6" * 64,
        },
        base_commit="1" * 40,
        suite_digest="2" * 64,
        planned_attempts=12,
        validations=[],
    )

    def report(*rows):
        return {**template, "attempts": list(rows)}

    l = [row("a", 1, 7, 3), row("a", 2, 22, 9)]
    r = [row("a", 2, 7, 9), row("a", 1, 50, 1)]
    left = report(
        *l,
        row("b", 1, 99),
        row("a", 3, 800, status="timeout"),
        row("c", 1, 47, status="verification_failed"),
        row("e", 1, 90),
        row("f", 1, 0, status="verification_failed"),
    )
    right = report(
        row("a", 3, 1),
        row("d", 1, 500),
        row("b", 1, 60, status="verification_failed"),
        *r,
        row("c", 1, 30, status="timeout"),
    )
    yield "empty", report(), report(), (0, 0, 0, 0, 0, 0, None, None)
    yield "even", left, right, (1, 1, 2, 1, 1, 2, 20.5, 33.5)
    yield "swapped", right, left, (1, 1, 2, 1, 2, 1, 33.5, 20.5)
    yield (
        "odd",
        report(*l, row("b", 1, 8, 6)),
        report(row("b", 1, 17, 2), *r),
        (0, 0, 3, 0, 0, 0, 14, 19),
    )
    yield (
        "no-common",
        report(row("a", 1, 10, status="timeout")),
        report(*r),
        (0, 1, 0, 0, 1, 0, None, None),
    )
    yield (
        "zero-time",
        report(row("a", 1, 0)),
        report(row("a", 1, 7)),
        (0, 0, 1, 0, 0, 0, 0, 7),
    )
    yield (
        "same-task",
        report(row("same", 2, 9, 2), row("same", 1, 7), row("same", 3, 5)),
        report(
            row("same", 1, 10, status="timeout"),
            row("same", 2, 20, 5),
            row("same", 3, 8, status="verification_failed"),
        ),
        (2, 0, 1, 0, 0, 0, 11, 25),
    )
    for field in ("base_commit", "suite_digest"):
        changed = copy.deepcopy(right)
        changed[field] = "3" * len(changed[field])
        yield field, left, changed, None
    duplicate = report(*l, l[0])
    yield "duplicate-left", duplicate, right, None
    yield "duplicate-right", left, duplicate, None
    yield "no-attempts", left, {k: v for k, v in right.items() if k != "attempts"}, None
    yield "corrupt-left", b'{"attempts":[', right, None
    yield "corrupt-right", left, b'{"attempts":[', None


def contract(value):
    argv, fields = value["args"], value["fields"]
    if (
        set(fields) != set(FIELDS)
        or not all(
            isinstance(p, list) and p and all(isinstance(k, str) and k for k in p)
            for p in fields.values()
        )
        or len({tuple(p) for p in fields.values()}) != len(FIELDS)
        or not isinstance(argv, list)
        or not all(isinstance(v, str) for v in argv)
        or argv.count("{left}") != 1
        or argv.count("{right}") != 1
    ):
        raise ValueError(
            "specify one argument per input and eight distinct output paths"
        )
    return argv, fields


def unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate output field")
    return result


def matches(raw, fields, expected):
    try:
        obj = json.loads(raw, object_pairs_hook=unique)
        for i, (name, want) in enumerate(zip(FIELDS, expected, strict=True)):
            value = obj
            for key in fields[name]:
                value = value[key]
            if want is None:
                if value is not None:
                    return False
            elif (
                type(value) not in (int, float)
                or value != want
                or not math.isfinite(value)
                or (i < 6 and type(value) is not int)
            ):
                return False
    except (TypeError, KeyError, ValueError, OverflowError):
        return False
    return True


def encode(data):
    return (
        data
        if isinstance(data, bytes)
        else json.dumps(data, ensure_ascii=False).encode()
    )


def probe(root, sandbox, mapping, output):
    argv, fields = contract(mapping)
    binary = root / "target/build/debug/orchestral-coding-eval"
    samples_dir = root.parent / "inputs"
    samples_dir.mkdir()
    results = {}
    invalid = []
    for key, left, right, expected in samples():
        if expected is None:
            invalid.append(key)
        folder = samples_dir / key
        folder.mkdir()
        paths = {"{left}": folder / "a.json", "{right}": folder / "b.json"}
        for var, data in zip(paths, (left, right), strict=True):
            paths[var].write_bytes(encode(data))

        def state(paths):
            return [
                (p.stat().st_ino, p.stat().st_mtime_ns, sha(p))
                if not p.is_symlink() and p.is_file()
                else None
                for p in paths.values()
            ]

        original = state(paths)
        args = [paths.get(arg, arg) for arg in argv]
        observed = []
        for rep in range(2 if expected is not None else 1):
            code, out, err = sandbox.run(binary, "compare", *args, timeout=10)
            (output / f"{key}-{rep}.log").write_text(out + "\n" + err)
            observed.append((code, out))
            if state(paths) != original:
                raise ValueError("input report changed")
        results[key] = (
            observed[0][0] > 0
            if expected is None
            else len(set(observed)) == 1
            and observed[0][0] == 0
            and matches(observed[0][1], fields, expected)
        )
    # An unknown subcommand exits with an error for every input. Require
    # successful parsing of ordinary reports before crediting rejection.
    if not results["even"]:
        for key in invalid:
            results[key] = None
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mapping", type=Path)
    parser.add_argument("output", type=Path)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--attempt", type=Path)
    group.add_argument("--baseline", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    mapping = json.loads(args.mapping.read_text(), object_pairs_hook=unique)
    contract(mapping)
    args.output.mkdir()
    with tempfile.TemporaryDirectory(prefix="compare-review-") as tmp:
        root = Path(tmp).resolve() / "workspace"
        practice.prepare(practice.TASKS["D17"], root)
        delta = None
        if args.attempt:
            attempt_dir = args.attempt.resolve()
            run = json.loads((attempt_dir / "result.json").read_text())
            if (
                run["task"] != "D17"
                or len(run["turns"]) != 1
                or snapshot(root)[0]
                != json.loads((attempt_dir / "initial.json").read_text())
            ):
                raise ValueError("wrong task, turns or fixture")
            turn = attempt_dir / "turn-1"
            for path in json.loads((turn / "delta.json").read_text()):
                if not (path.startswith(str(PACKAGE) + "/") or path.endswith(".md")):
                    raise ValueError("other changes need separate review")
            overlay(root, turn)
            delta = sha(turn / "delta.json")
        sandbox = Sandbox(root)
        code, out, err = sandbox.run(
            "cargo", "build", "--locked", "--offline", "-p", "orchestral-coding-eval"
        )
        (args.output / "build.log").write_text(out + "\n" + err)
        checks = probe(root, sandbox, mapping, args.output) if code == 0 else {}
        result = {
            "task": "D17",
            "driver": sha(Path(__file__)),
            "mapping": mapping,
            "delta": delta,
            "build": code,
            "checks": checks,
            "behavior": bool(checks and all(checks.values())),
            "full_review": "pending",
        }
        save(args.output / "checks.json", result)
        print(result["behavior"], flush=True)


if __name__ == "__main__":
    main()
