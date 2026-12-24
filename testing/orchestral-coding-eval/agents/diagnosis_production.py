"""Replay the pinned diagnosis package with the original tests, then the frozen extra assertion."""

import argparse
import os
import tempfile
from pathlib import Path

from d_packets import bound_rows
from diagnosis_sensitivity import outcomes
from diagnosis_timeline import TARGETS
from exercise_receipts import delivered, read
from exercises import HERE, practice, save, sha, snapshot
from holdout_checks import overlay
from public_replay import schedule
from rust_checks import EXPECTED, PACKAGE, PROBES, Sandbox

MARK = "#[cfg(test)]\nmod tests {"
EXTRA = {
    "D09": "independent_archive_boundaries",
    "D10": "verify::independent_test_selection",
}
OTHERS = {
    "D09": [
        {"apps/orchestral-cli/src/tui/insights.rs"},
        {"plugins/orchestral-agent-claude/src/history.rs"},
        {
            "testing/orchestral-harbor/src/orchestral_harbor/agent.py",
            "testing/orchestral-harbor/tests/test_agent.py",
            "testing/orchestral-harbor/src/orchestral_harbor/__pycache__/agent.cpython-314.pyc",
            "testing/orchestral-harbor/tests/__pycache__/test_agent.cpython-314.pyc",
        },
    ],
    "D10": [
        {
            "core/orchestral-runtime/src/tools/builtin/model_output.rs",
            "core/orchestral-runtime/src/tools/builtin/model_output/tests.rs",
        }
    ],
}


def production(start, submission):
    if any(
        text.count(MARK) != 1 or text.count("#[cfg(test)]") != 1
        for text in (start, submission)
    ):
        raise ValueError("cannot isolate test module")
    body, tests = submission.split(MARK)
    if "#[test]" in body or not tests.rstrip().endswith("}"):
        raise ValueError("unexpected test layout")
    original = start.split(MARK)[1]
    return body + MARK + original, tests != original


def candidate(root, task, attempt):
    if snapshot(root)[0] != read(attempt / "initial.json"):
        raise ValueError("initial tree changed")
    turn = attempt / "turn-1"
    source = task["edits"][0][0]
    changed = set(read(turn / "delta.json"))
    if changed != {source} and changed not in OTHERS[task["id"]]:
        raise ValueError("unreviewed delta")
    # No unrelated package is compiled. Validate all archived bytes, including
    # changes outside this package, before extracting its production module.
    buffer = root.parent / "overlay"
    buffer.mkdir()
    overlay(buffer, turn)
    altered = False
    if source in changed:
        path = root / source
        code, altered = production(path.read_text(), (buffer / source).read_text())
        path.write_text(code)
    return {
        "delta": sha(turn / "delta.json"),
        "outside_package": source not in changed,
        "test_module_changed": altered,
    }


def run_once(task, dest, probe, attempt=None, reference=False):
    name = task["id"]
    dest.mkdir()
    with tempfile.TemporaryDirectory(prefix="retained-diag-") as tmp:
        root = Path(tmp).resolve() / "ws"
        practice.prepare({**task, "edits": []} if reference else task, root)
        meta = candidate(root, task, attempt) if attempt else {}
        meta["module"] = sha(root / task["edits"][0][0])
        sandbox = Sandbox(root)
        for key in ("original", "extended"):
            names = sorted(EXPECTED)
            if key == "extended":
                module = PROBES[name][0]
                with (root / PACKAGE / "src" / module).open("a") as f:
                    f.write("\n" + probe.read_text())
                names.append(EXTRA[name])
            before = snapshot(root)[0]
            code, stdout, stderr = sandbox.run(
                "cargo", "test", "--locked", "--offline", "-p", "orchestral-coding-eval"
            )
            log = dest / (key + ".log")
            log.write_text(stdout)
            (dest / (key + ".stderr")).write_text(stderr)
            if snapshot(root)[0] != before:
                raise ValueError("test changed source tree")
            failures = outcomes(code, stdout, sorted(names))
            meta[key] = {"exit": code, "failed": failures, "log": sha(log)}
            if attempt is None or meta["outside_package"]:
                expected = [] if reference else [TARGETS[name]]
                if key == "extended" and not reference:
                    expected.append(EXTRA[name])
                if failures != sorted(expected):
                    raise ValueError("unexpected control verdict")
        save(dest / "receipt.json", meta)
        return meta


def main(root, registration, continuation, collection, output):
    catalog = bound_rows(collection, registration, continuation)
    controls = HERE.parent / "reports/2026-12-23-rust-controls.json"
    fixtures = read(controls)
    if fixtures["source"] != practice.SUITE["revision"]:
        raise ValueError("different control source")
    output.mkdir()
    rows = []
    samples = {}
    for name in TARGETS:
        probe = HERE / "checks" / PROBES[name][1]
        if {r["check"] for r in fixtures["samples"] if r["task"] == name} != {
            sha(probe)
        }:
            raise ValueError("changed probe")
        task = practice.TASKS[name]
        trials = schedule(root, registration, continuation, name)
        samples[name] = {"probe": sha(probe)}
        for mode in ("seeded", "healthy"):
            samples[name][mode] = run_once(
                task, output / (name + "-" + mode), probe, reference=mode == "healthy"
            )
            print(name, mode, flush=True)
        for order, attempt, result in trials:
            entry = catalog.pop(tuple(order))
            if (
                sha(attempt / "result.json") != entry["result"]
                or sha(attempt / "window.json") != entry["window"]
                or delivered(attempt, task, result) is not entry["delivered"]
                or len(result["turns"]) != 1
            ):
                raise ValueError("mismatched trial")
            row = run_once(task, output / attempt.name, probe, attempt=attempt)
            rows.append(
                {
                    "order": order,
                    "result": entry["result"],
                    "delivered": entry["delivered"],
                    **row,
                }
            )
            print(
                attempt.name,
                row["original"]["failed"],
                row["extended"]["failed"],
                flush=True,
            )
    save(
        output / "report.json",
        {
            "scope": "Production-only package with 11 original tests, then the prior independent probe. No grade for delivery, explanation, submitted tests or other changes.",
            "registration": sha(registration),
            "collection": sha(collection),
            "controls": sha(controls),
            "sources": {
                f: sha(HERE / f)
                for f in (
                    "diagnosis_production.py",
                    "diagnosis_sensitivity.py",
                    "rust_checks.py",
                    "public_replay.py",
                    "holdout_checks.py",
                )
            },
            "samples": samples,
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    ap = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "registration", "continuation", "collection", "output"):
        ap.add_argument(arg, type=Path)
    main(**vars(ap.parse_args()))
