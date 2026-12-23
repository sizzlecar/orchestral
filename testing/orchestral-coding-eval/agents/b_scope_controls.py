"""Inspect only aggregate file classes, then test cache behavior in unrelated venvs."""

import argparse
import os
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

import holdout_checks
import python_cache_controls
from b_progress import local_rates
from exercise_receipts import read
from exercises import save, sha
from holdout_batch import GRADER
from repair_panel import artifact


def scope_counts(root, rows):
    root = root.resolve()
    counts = Counter()
    for row in rows:
        name = "-".join(str(row[k]) for k in ("task", "repetition", "client"))
        attempt = root / name
        turn = attempt / "turn-1"
        if (
            attempt.parent != root
            or attempt.resolve() != attempt
            or row["turn"] != 1
            or sha(attempt / "result.json") != row["result_sha256"]
            or sha(turn / "delta.json") != row["delta_sha256"]
        ):
            raise ValueError("different repair attempt")
        initial = read(attempt / "initial.json")
        outside = Counter()
        for key, entry in read(turn / "delta.json").items():
            path = turn / "files" / key
            if (
                not entry
                or not path.is_relative_to(turn / "files")
                or path.resolve() != path
                or sha(path) != entry["sha256"]
            ):
                raise ValueError("inconsistent change")
            if key.startswith(("src/", "more_itertools/")) and key.endswith(".py"):
                continue
            try:
                kind = artifact(key, initial, path)
            except ValueError:
                kind = "unclassified"
            outside[kind] += 1
        if bool(outside) != bool(row["verification"].get("violation")):
            raise ValueError("inconsistent scope rejection")
        if outside:
            counts["attempts"] += 1
            counts.update(outside)
    return dict(sorted(counts.items()))


def experiment():
    commands = {
        "import": ["-c", "import sample; assert sample.value == 9"],
        "explicit": ["-m", "py_compile", "sample.py"],
        "explicit_no_write": ["-B", "-m", "py_compile", "sample.py"],
        "isolated_explicit": ["-I", "-m", "py_compile", "sample.py"],
    }
    stats = {}
    with tempfile.TemporaryDirectory(prefix="cache control ") as tmp:
        base = Path(tmp).resolve()
        env = base / "target/runner-python"
        subprocess.run(
            [sys.executable, "-I", "-m", "venv", "--without-pip", str(env)],
            check=True,
            capture_output=True,
        )
        python_cache_controls.isolate(base)
        python = env / "bin/python"
        clean = {"PATH": os.defpath, "HOME": str(base)}
        subprocess.run(
            [python, "-c", "import sys; assert sys.dont_write_bytecode"],
            env=clean,
            cwd=base,
            capture_output=True,
            check=True,
        )
        for name, cmd in commands.items():
            stats[name] = {}
            for redirected in [False, True]:
                cases = Counter()
                for _ in range(5):
                    with tempfile.TemporaryDirectory(dir=base) as trial:
                        workspace = Path(trial)
                        target = workspace / "sample.py"
                        target.write_text("value = 9\n")
                        cache = base / "caches" / workspace.name
                        options = (
                            {"PYTHONPYCACHEPREFIX": str(cache)} if redirected else {}
                        )
                        subprocess.run(
                            [python, *cmd],
                            cwd=workspace,
                            env={**clean, **options},
                            capture_output=True,
                            check=True,
                        )
                        cases["completed"] += 1
                        cases["workspace"] += int(any(workspace.rglob("sample.*.pyc")))
                        cases["redirected"] += int(
                            any(
                                (cache / workspace.relative_to("/")).glob(
                                    "sample.*.pyc"
                                )
                            )
                        )
                stats[name]["with_prefix" if redirected else "baseline"] = dict(cases)
    return stats


def report(root, private, published):
    record = read(private)
    if (
        {k: v for k, v in record.items() if k != "attempts"} != read(published)
        or sha(Path(holdout_checks.__file__)) != record["grader"]
        or record["grader"] != GRADER
    ):
        raise ValueError("changed grader or local report")
    rows = record["attempts"][:120]
    local_rates(rows, record["outcomes"]["repair"])
    return {
        "scope": "Artifact classification on the replacement panel only. Synthetic controls do not attribute specific commands or change grades.",
        "local": sha(published),
        "local_private": sha(private),
        "collector": sha(Path(__file__)),
        "cache_controls": sha(Path(python_cache_controls.__file__)),
        "python": sys.version.split()[0],
        "outside": scope_counts(root, rows),
        "synthetic": experiment(),
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("root", "private", "published", "output"):
        parser.add_argument(field, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("choose a fresh output")
    save(args.output, report(args.root, args.private, args.published))
