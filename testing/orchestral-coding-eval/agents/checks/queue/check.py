"""Extra D05 diagnostic. Exercise cold starts and bursts of claimants, without inspecting storage."""

import concurrent.futures
import subprocess
import sys
import tempfile
import threading
from collections import Counter
from pathlib import Path


def exercise(call):
    def take_four(expected):
        gate = threading.Barrier(4, timeout=10)

        def take():
            gate.wait()
            return call("take")

        with concurrent.futures.ThreadPoolExecutor(4) as pool:
            actual = [pool.submit(take) for _ in range(4)]
            received = Counter(f.result() for f in actual)
        if received != Counter(expected):
            raise ValueError(f"claim mismatch {received!r}")

    take_four(["empty"] * 4)
    for i in range(3):
        items = [f"任务 {i}", f"test-{i}"]
        for key in items:
            if call("add", key) != "added":
                raise ValueError("new item rejected")
        take_four([*items, "empty", "empty"])
        for key in items:
            if call("done", key) != "done" or call("add", key) != "duplicate":
                raise ValueError("claim not persisted or completed ID reused")
        if call("take") != "empty":
            raise ValueError("unexpected pending item")


def run(directory, db):
    def call(*args):
        result = subprocess.run(
            [sys.executable, "-B", "queue_cli.py", str(db), *args],
            cwd=directory,
            capture_output=True,
            timeout=10,
            check=False,
        )
        if (
            result.returncode
            or not result.stdout.endswith(b"\n")
            or result.stdout.count(b"\n") != 1
        ):
            raise ValueError((args, result.returncode, result.stdout, result.stderr))
        return result.stdout[:-1].decode("utf-8")

    exercise(call)


if __name__ == "__main__":
    name, root = sys.argv[1:]
    if name != "D05":
        raise ValueError(name)
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(root), Path(tmp) / "queue.db")
    print(f"{name} behavioral probe passed")
