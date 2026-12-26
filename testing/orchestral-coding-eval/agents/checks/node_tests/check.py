"""Run the submitted Node suite in a separate sandbox, using the supplied command."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

NODE = Path("/opt/homebrew/bin/node")


def totals(output):
    lines = output.splitlines()
    names = ["tests", "pass", "fail", "cancelled", "skipped", "todo"]
    result = {}
    for name in names:
        values = [m[1] for s in lines if (m := re.fullmatch(rf"ℹ {name} (\d+)", s))]
        if len(values) != 1:
            raise ValueError(f"missing or ambiguous {name}")
        result[name] = int(values[0])
    if result["tests"] != sum(result[k] for k in names[1:]):
        raise ValueError("inconsistent totals")
    return result


if __name__ == "__main__":
    task, folder = sys.argv[1:]
    env = {**os.environ, "PATH": f"{NODE.parent}:/usr/bin:/bin"}
    proc = subprocess.run(
        [NODE, "--test"],
        cwd=folder,
        env=env,
        capture_output=True,
        timeout=45,
        check=False,
    )
    data = totals(proc.stdout.decode("utf-8"))
    print(json.dumps(data))
    if proc.returncode or data["pass"] < 1 or data["fail"] or data["cancelled"]:
        raise SystemExit(1)
    print(f"{task} behavioral probe passed")
