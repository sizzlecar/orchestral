"""Exercise new Python development cases via their public stdin CLI."""

import json
import subprocess
import sys
from pathlib import Path


def samples(task):
    for bad in ["", "[", "null", "{}", "[false]", "[5.0]", "[] []"]:
        yield bad, None
    if task == "DP1":
        yield "[]", {}
        yield '[["a",3,6],["a",8,1],["a",0,2],["雪",0,1],["A",2,2]]', {"a": 5, "雪": 1}
        yield '[[" ",0,12345678901234567890]]', {" ": 12345678901234567890}
        for bad in [
            '["",1,2]',
            '["b",1]',
            '["b",-1,2]',
            "[false,2,2]",
            '["b",1,false]',
            '["b",1.5,1]',
            '["b",0,-1]',
            '["b",1,2,3]',
        ]:
            yield '[["ok",0,1],' + bad + "]", None
    elif task == "DP2":
        yield "[]", []
        yield "[60,60,30,31,29,1]", [60, 60, 30, 60, 1]
        yield "[15,15,1,30,59,1,60]", [31, 30, 60, 60]
        yield json.dumps([1] * 181), [60, 60, 60, 1]
        for bad in ["[1,61]", "[60,0]", "[30,-1]", "[1,true]", '["5"]', "[null]"]:
            yield bad, None
    elif task == "DP3":
        yield "[]", []
        yield (
            json.dumps([" ", "\t", " Ä ", "ä", "ß", "SS", "SeA", " sea", "雪", "雪 "]),
            ["Ä", "ß", "SeA", "雪"],
        )
        yield (
            json.dumps(["Ａ", "A", "A  b", "a b", " Σ", "ς ", "σ"]),
            ["Ａ", "A", "A  b", "a b", "Σ"],
        )
        for bad in ['["a", null]', "[[]]", '["x",0]', '["",{}]']:
            yield bad, None
    else:
        raise ValueError("unknown case")


def matches(value, expected):
    if type(value) is not type(expected):
        return False
    if isinstance(expected, list):
        return len(value) == len(expected) and all(
            matches(a, b) for a, b in zip(value, expected)
        )
    if isinstance(expected, dict):
        return value.keys() == expected.keys() and all(
            matches(value[k], v) for k, v in expected.items()
        )
    return value == expected


def verify(root, task):
    for data, expected in samples(task):
        proc = subprocess.run(
            [sys.executable, "-B", "main.py"],
            cwd=root,
            check=False,
            input=data.encode(),
            capture_output=True,
            timeout=5,
        )
        if expected is None:
            if proc.returncode != 2 or proc.stdout:
                raise ValueError("incorrect input rejection")
        elif proc.returncode or not matches(json.loads(proc.stdout), expected):
            raise ValueError("incorrect output")


if __name__ == "__main__":
    name, path = sys.argv[1:]
    verify(Path(path), name)
    print(f"{name} behavioral probe passed")
