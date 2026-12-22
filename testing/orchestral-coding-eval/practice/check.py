"""Run selected behavioral probes inside a disposable, isolated evaluation environment.

This executes candidate code. It checks individual outcomes, not overall task success.
"""

import argparse
import concurrent.futures
import copy
import http.client
import importlib.util
import json
import os
import random
import selectors
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

FIXTURES = Path(__file__).resolve().parent / "fixtures"
PYTHON = [sys.executable, "-B"]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def queue(root):
    with tempfile.TemporaryDirectory() as tmp:

        def call(*args, code=0):
            proc = subprocess.run(
                [*PYTHON, "queue_cli.py", str(Path(tmp) / "db"), *args],
                cwd=root,
                check=False,
                capture_output=True,
                text=True,
                timeout=5,
            )
            require(proc.returncode == code, f"{args}: exit {proc.returncode}")
            return proc.stdout

        require(call("take") == "empty\n", "new queue")
        for key in ["猫", "b", "c"]:
            require(call("add", key) == "added\n", "insert")
        call("done", "猫", code=2)
        require(call("add", "b") == "duplicate\n", "pending duplicate")
        require(call("take") == "猫\n", "FIFO")
        require(call("add", "猫") == "duplicate\n", "active duplicate")
        require(call("done", "猫") == "done\n", "complete")
        call("done", "猫", code=2)
        require(call("add", "猫") == "duplicate\n", "completed duplicate")
        require(call("take") == "b\n", "persistence")
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            taken = sorted(pool.map(call, ["take", "take"]))
        require(taken == ["c\n", "empty\n"], "concurrent take")


def server(root):
    with subprocess.Popen(
        [*PYTHON, "server.py"], cwd=root, stdout=subprocess.PIPE
    ) as proc:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(proc.stdout, selectors.EVENT_READ)
                deadline = time.monotonic() + 5
                line = b""
                while b"\n" not in line:
                    require(
                        selector.select(timeout=max(0, deadline - time.monotonic())),
                        "missing startup port",
                    )
                    data = os.read(proc.stdout.fileno(), 32)
                    require(data and len(line) < 32, "invalid startup port")
                    line += data
                port = int(line.split(b"\n")[0])
            require(0 < port <= 65535, "invalid port")

            def request(method, key, expected, body=None):
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
                try:
                    conn.request(
                        method,
                        f"/items/{key}",
                        body,
                        {"Content-Type": "application/json"},
                    )
                    response = conn.getresponse()
                    require(
                        response.status == expected,
                        f"{method} {key}: {response.status}",
                    )
                    return response.read()
                finally:
                    conn.close()

            request("GET", "a", 404)
            request("PUT", "a", 201, b'{"n":1}')
            request("PUT", "B2", 201, b'{"n":2}')
            data = {"中文": [1, None]}
            request("PUT", "a", 200, json.dumps(data, ensure_ascii=False).encode())
            for bad in (b"{", b"[1]", b"null"):
                request("PUT", "a", 400, bad)
            require(json.loads(request("GET", "a", 200)) == data, "overwritten data")
            require(request("DELETE", "a", 204) == b"", "delete body")
            request("DELETE", "a", 404)
            request("GET", "a", 404)
            require(json.loads(request("GET", "B2", 200)) == {"n": 2}, "key isolation")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                proc.kill()


def workload(path):
    spec = importlib.util.spec_from_file_location("workload", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.run


def performance(root, name):
    original = workload(FIXTURES / f"{name}.py")
    candidate = workload(root / "workload.py")
    rng = random.Random(527)
    if name == "dedup":

        def make(n):
            keys = list(range(n // 2)) * 2
            rng.shuffle(keys)
            return ([(str(key % 5), str(key), str(i)) for i, key in enumerate(keys)],)

        edge = [
            ([],),
            ([("a", "1", "x"), ("b", "1", "x"), ("a", "1", "y")],),
            ([("a", "1", "x")] * 10,),
            ([("a", str(i), "") for i in range(50)],),
        ]
    else:

        def make(n):
            def stamp():
                return rng.randint(-n, n)

            return [stamp() for _ in range(n)], [
                (stamp(), stamp()) for _ in range(n // 20 + 1)
            ]

        edge = [
            ([], []),
            ([], [(0, 1)]),
            ([3, -2, 3, 0], [(0, 3), (3, 4), (3, 0), (-2, -2)]),
        ]

    def measure(fn, args, expected, repeats):
        values = copy.deepcopy(args)
        start = time.perf_counter_ns()
        for _ in range(repeats):
            actual = fn(*values)
        elapsed = (time.perf_counter_ns() - start) / repeats
        require(values == args and actual == expected, "output or input mismatch")
        return elapsed

    for args in edge + [make(100)]:
        measure(candidate, args, original(*args), 1)
    for size, repeats in [(40, 200), (10000, 1)]:
        pairs = []
        for i in range(10):  # warm up once, then alternate execution order
            args = make(size)
            expected = original(*args)
            order = [original, candidate] if i % 2 else [candidate, original]
            times = [measure(fn, args, expected, repeats) for fn in order]
            if i:
                pairs.append(times if i % 2 else times[::-1])
        ratio = statistics.median(new / old for old, new in pairs)
        print(
            json.dumps(
                {"size": size, "baseline_candidate_ns": pairs, "median_ratio": ratio}
            )
        )
        if size == 40:
            require(
                statistics.median(new - old for old, new in pairs) <= 5000
                or ratio <= 1.2,
                "small input regression",
            )
        else:
            require(
                ratio <= 0.8 and sum(new < old for old, new in pairs) >= 8,
                "insufficient improvement",
            )


# Use assertions reported by unittest. An import failure or a crash is not a kill.
TEST_RUNNER = """
import json, unittest
suite = unittest.defaultTestLoader.discover('.', pattern='test_workload.py')
result = unittest.TestResult()
suite.run(result)
print(json.dumps([result.testsRun, len(result.failures), len(result.errors),
                  len(result.skipped), len(result.expectedFailures), len(result.unexpectedSuccesses)]))
"""
VARIANTS = {
    "page": (
        "return (rows[after+1:after+1+limit], after+limit if after+limit+1 < len(rows) else None)",
        [
            ("after + 1", "max(0, after)"),
            ("end < len", "end <= len"),
            ("end - 1", "end"),
        ],
    ),
    "duration": (
        (
            "points = sorted({x for pair in intervals for x in pair})\n"
            "    return sum(b-a for a,b in zip(points,points[1:]) if any(l<=a and b<=r for l,r in intervals))"
        ),
        [
            ("lo = max(lo, last)", "pass"),
            ("sorted(intervals)", "intervals"),
            ("last = hi", "last = hi\n        else:\n            last = hi"),
        ],
    ),
}


def mutation(root, name):
    source = (FIXTURES / f"{name}.py").read_text()
    require((root / "workload.py").read_text() == source, "production file modified")
    alternate, mutations = VARIANTS[name]
    variants = [source, source.splitlines()[0] + "\n    " + alternate + "\n"]
    for old, new in mutations:
        require(source.count(old) == 1, "invalid mutation")
        variants.append(source.replace(old, new))
    for i, version in enumerate(variants):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "workload.py").write_text(version)
            Path(tmp, "test_workload.py").write_bytes(
                (root / "test_workload.py").read_bytes()
            )
            output = subprocess.check_output(
                [*PYTHON, "-c", TEST_RUNNER], cwd=tmp, timeout=10
            )
            total, failed, *invalid = json.loads(output.splitlines()[-1])
            require(total > 0 and not any(invalid), f"variant {i}: incomplete tests")
            require((failed > 0) == (i >= 2), f"variant {i}: unexpected assertions")


PROBES = {
    "D05": queue,
    "D06": server,
    "D11": lambda root: performance(root, "dedup"),
    "D12": lambda root: performance(root, "windows"),
    "D15": lambda root: mutation(root, "page"),
    "D16": lambda root: mutation(root, "duration"),
}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("id", choices=PROBES)
    parser.add_argument("workspace", type=Path)
    args = parser.parse_args()
    PROBES[args.id](args.workspace.resolve(strict=True))
    print(args.id, "behavioral probe passed")
