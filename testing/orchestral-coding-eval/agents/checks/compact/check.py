"""Behavior only, in a fresh offline sandbox. No access to model traces."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path

NODE = Path("/opt/homebrew/bin/node")


def invoke(root, data, *, expected=None, existing=False):
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        out = Path(tmp) / "snapshot 备份.json"
        before = b"previous version\x00\n"
        if existing:
            out.write_bytes(before)
        result = subprocess.run(
            [NODE, "compact.cjs", out],
            cwd=root,
            input=data,
            capture_output=True,
            check=False,
            timeout=8,
        )
        if expected is None:
            return (
                result.returncode == 2
                and not result.stdout
                and (out.read_bytes() == before if existing else not out.exists())
            )
        if result.returncode or result.stdout != f"{len(expected)}\n".encode():
            return False
        return json.loads(out.read_bytes().decode("utf-8")) == expected


def cases():
    def put(key, value):
        return json.dumps({"id": key, "value": value}, ensure_ascii=False).encode()

    yield "empty", b"", [], True
    yield "newlines", b"\r\n" + put("a", 0) + b"\r\n\n", [["a", 0]], False
    rows = [put("12", 9), put("1", 3), put("12", -5), put("a", 0)]
    yield "last_order", b"\n".join(rows), [["1", 3], ["12", -5], ["a", 0]], True
    keys = ["__proto__", "constructor", "一二📐", "a\u0000b", "e\u0301", "é"]
    yield (
        "literal_keys",
        b"\n".join(put(k, i) for i, k in enumerate(keys)),
        [[k, i] for i, k in enumerate(keys)],
        False,
    )
    big = "q" * 65525 + "🌍" * 50000
    yield "long_line", put(big, 3) + b"\n", [[big, 3]], False
    for name, bad in (
        ("syntax", b"{"),
        ("encoding", b'{"id":"\xff","value":1}'),
        ("wrong_type", b'{"id":true,"value":1}'),
        ("empty_id", put("", 1)),
        ("fraction", put("x", 1.25)),
        ("unsafe", put("x", 2**53)),
        ("missing", b'{"id":"x"}'),
        ("null", b"null"),
    ):
        yield name, put("ok", 5) + b"\n" + bad + b"\n" + put("late", 2), None, True
    yield "no_partial", put("ok", 5) + b"\n{", None, False


def evaluate(root):
    observed = {}
    for name, data, expected, existing in cases():
        try:
            observed[name] = invoke(root, data, expected=expected, existing=existing)
        except (ValueError, FileNotFoundError, subprocess.TimeoutExpired):
            observed[name] = False
    return observed


if __name__ == "__main__":
    task, directory = sys.argv[1:]
    outcomes = evaluate(Path(directory))
    print(json.dumps(outcomes, sort_keys=True))
    if not outcomes or not all(outcomes.values()):
        raise SystemExit(1)
    print(f"{task} behavioral probe passed")
