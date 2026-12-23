"""Exercise the public CLI from outside each development submission."""

import json
import random
import subprocess
import sys
import tempfile
from pathlib import Path


def exact(value, expected):
    if type(value) is not type(expected):
        return False
    if isinstance(expected, list):
        return len(value) == len(expected) and all(map(exact, value, expected))
    if isinstance(expected, dict):
        return value.keys() == expected.keys() and all(
            exact(value[k], v) for k, v in expected.items()
        )
    return value == expected


def check(root, script, arg, expected, stdin=""):
    result = subprocess.run(
        [sys.executable, "-B", script, str(arg)],
        input=stdin.encode(),
        cwd=root,
        capture_output=True,
        timeout=5,
    )
    if expected is None:
        if result.returncode != 2 or result.stdout:
            raise ValueError("invalid input must exit 2 without output")
    elif result.returncode or not exact(json.loads(result.stdout), expected):
        raise ValueError("unexpected command result")


def totals(root, tmp):
    file = tmp / "input case.csv"
    for data, expected in [
        ("tenant,cents\n", {}),
        ('tenant,cents\r\n"甲,乙",+3\r\nB,-9\r\n"甲,乙",-5\r\n',
         {"甲,乙": -2, "B": -9}),
        ("tenant,cents\nx,9007199254740995\nx,-2\ny,0\n", {"x": 9007199254740993, "y": 0}),
        *[("tenant,cents\nprevious,1\n" + bad + "\n", None)
          for bad in ("x,3.5", "x", "x,2,3", ",9", "x,", "x,0xFF")],
    ]:
        file.write_bytes(data.encode())
        check(root, "totals.py", file, expected)
        if file.read_bytes() != data.encode():
            raise ValueError("input changed")


def inventory(root, tmp):
    base = tmp / "input"
    check(root, "inventory.py", base, None)
    base.mkdir()
    check(root, "inventory.py", base, [])
    files = {".dot": b"", "sub/a.txt": "雪".encode(), "Z": b"1", "a b/data": b"\0\n"}
    for name, data in files.items():
        path = base / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    (base / "alias").symlink_to("Z")
    (base / "link").symlink_to("sub", target_is_directory=True)
    check(root, "inventory.py", base / "Z", None)
    expected = [{"path": k, "size": len(v)} for k, v in sorted(files.items())]
    check(root, "inventory.py", base, expected)
    if any((base / k).read_bytes() != v for k, v in files.items()):
        raise ValueError("input changed")


def free(root, tmp):
    rng = random.Random(802)
    for length, spans in [(12, []), (11, [[9, 16], [4, 7], [7, 9], [5, 6], [-5, 1]])] + [
        (25, [rng.sample(range(-4, 32), 2) for _ in range(n)]) for n in range(1, 9)
    ]:
        spans = [sorted(pair) for pair in spans]
        expected = []
        for t in range(length):
            if any(a <= t < b for a, b in spans):
                continue
            if expected and expected[-1][1] == t:
                expected[-1][1] += 1
            else:
                expected.append([t, t + 1])
        check(root, "free.py", length, expected, json.dumps(spans))
    for bad in ("bad", "[[true,2]]", "[[2,2]]", "[[3,2]]", "[[0,2.1]]", "[[1]]"):
        check(root, "free.py", 5, None, bad)
    for bad in (0, -2, "x"):
        check(root, "free.py", bad, None, "[]")


if __name__ == "__main__":
    name, path = sys.argv[1:]
    with tempfile.TemporaryDirectory() as scratch:
        {"DG1": totals, "DG2": inventory, "DG3": free}[name](
            Path(path), Path(scratch)
        )
    print(f"{name} behavioral probe passed")
