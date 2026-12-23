"""Run the documented unittest command directly inside the existing Python probe sandbox."""

import os
import re
import subprocess
import sys
from pathlib import Path

COMMAND = re.compile(
    r"python3 -m unittest(?: discover(?: -s tests)?(?: -v)?| -v(?: test_\w+\.py)?)"
)


def documented(text):
    options = {s.strip() for s in text.splitlines() if COMMAND.fullmatch(s.strip())}
    if len(options) != 1:
        raise ValueError("expected one supported unittest command")
    return options.pop().split()[1:]


def count_success(output):
    footer = re.findall(rb"^Ran (\d+) tests? in [0-9.]+s$", output, re.MULTILINE)
    if (
        len(footer) != 1
        or int(footer[0]) < 1
        or output.rstrip().splitlines()[-1:] != [b"OK"]
    ):
        raise ValueError("incomplete, skipped, failed or empty suite")
    return int(footer[0])


if __name__ == "__main__":
    name, directory = sys.argv[1:]
    root = Path(directory)
    args = documented((root / "README.md").read_text())
    run = subprocess.run(
        [sys.executable, *args],
        check=False,
        cwd=root,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=60,
        env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"),
    )
    sys.stdout.buffer.write(run.stdout)
    sys.stdout.buffer.flush()
    run.check_returncode()
    count_success(run.stdout)
    print(f"{name} behavioral probe passed")
