"""Compare two local verification schedules in an isolated archive of the public A base."""

import argparse
import json
import statistics
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from exercises import save, sha
from native import environment

BASE = "3cef7ef8abb644cb7ff9a8eaaaf7f14a0569a907"
TEST = "cargo test --locked --offline -p orchestral-core --lib model_retry::tests"
FORMAT = "cargo fmt --all -- --check"


def check(root, env, cmd):
    start = time.perf_counter_ns()
    result = subprocess.run(
        cmd.split(), cwd=root, env=env, capture_output=True, check=True, timeout=180
    )
    end = time.perf_counter_ns()
    names = sorted(
        line
        for line in result.stdout.decode().splitlines()
        if line.startswith("test ") and line.endswith(" ... ok")
    )
    if cmd == TEST and (not names or b"test result: ok." not in result.stdout):
        raise ValueError("no passing test evidence")
    return {
        "start": start,
        "end": end,
        "names": names,
        "exit": result.returncode,
        "compiled": b"Compiling orchestral-core" in result.stderr,
        "lock_message": b"waiting for file lock" in result.stderr,
    }


def compare(root, env):
    reference = check(root, env, TEST)["names"]
    check(root, env, FORMAT)
    path = root / "core/orchestral-core/src/model_retry.rs"
    source = sha(path)
    rows = []
    for n in range(6):
        for concurrent in [False, True] if n % 2 == 0 else [True, False]:
            path.touch(exist_ok=True)
            with ThreadPoolExecutor(max_workers=2 if concurrent else 1) as pool:
                tasks = [pool.submit(check, root, env, cmd) for cmd in (TEST, FORMAT)]
                test, fmt = [t.result() for t in tasks]
            if (
                test["names"] != reference
                or not test["compiled"]
                or sha(path) != source
            ):
                raise ValueError("not the same rebuilt test")
            start = min(test["start"], fmt["start"])
            for event in (test, fmt):
                for key in ("start", "end"):
                    event[key] -= start
            rows.append(
                {
                    "concurrent": concurrent,
                    "test": test,
                    "format": fmt,
                    "elapsed_ns": max(test["end"], fmt["end"]),
                    "overlap_ns": max(
                        0,
                        min(test["end"], fmt["end"]) - max(test["start"], fmt["start"]),
                    ),
                }
            )
    return {
        "rows": rows,
        "median_ms": {
            key: round(
                statistics.median(
                    r["elapsed_ns"] for r in rows if r["concurrent"] == value
                )
                / 1e6,
                2,
            )
            for key, value in [("serial", False), ("parallel", True)]
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("settings", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.output.exists():
        raise ValueError("require fresh output")
    tools = {
        k: Path(v) for k, v in json.loads(args.settings.read_text())["tools"].items()
    }
    with tempfile.TemporaryDirectory() as work:
        home, root, tmp = [
            Path(work).resolve() / n for n in ("home", "workspace", "tmp")
        ]
        for directory in (home, root, tmp):
            directory.mkdir()
        archive = subprocess.check_output(
            ["git", "archive", BASE], cwd=Path(__file__).resolve().parents[3]
        )
        subprocess.run(["tar", "-xf", "-"], input=archive, cwd=root, check=True)
        env = environment(home, root, tools, tmp)
        result = compare(root, env)
        save(
            args.output,
            {
                "scope": "Offline scheduling probe only. Trusted fixed commands, no agent, warm dependencies, forced library rebuilds. Lock messages are not a lock trace.",
                "source": sha(Path(__file__)),
                "base": BASE,
                "test": TEST,
                "format": FORMAT,
                **result,
            },
        )
        print(result["median_ms"])
