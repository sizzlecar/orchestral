"""Rebuild a D exercise from captured deltas and run its independent Python probe."""

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

from exercises import practice, save, sha, snapshot
from holdout_checks import overlay

sys.path.insert(0, str(practice.HERE))
from check import PROBES


def run_probe(name, root, scratch, *, checks=practice.HERE):
    paths = [root, scratch, checks]

    def path(p):
        return "(subpath " + json.dumps(str(p)) + ")"

    # Only D06 requires a loopback HTTP server. No outbound internet access.
    network = (
        """
(allow network-bind (local ip "localhost:*"))
(allow network-inbound (local ip "localhost:*"))
(allow network-outbound (remote ip "localhost:*"))
"""
        if name == "D06"
        else ""
    )
    profile = f"""(version 1)
(allow default)
(deny network*)
{network}
(deny file-read-data {path(Path.home())})
(allow file-read-data {" ".join(path(p) for p in paths)})
(deny file-write*)
(allow file-write* {path(root)} {path(scratch)} (literal "/dev/null") (subpath "/dev/fd"))
"""
    command = [
        "/usr/bin/sandbox-exec",
        "-p",
        profile,
        # Invoke the actual interpreter. A launcher under the evaluator's
        # private venv would otherwise try to read its denied pyvenv.cfg.
        str(Path(sys.executable).resolve()),
        "-I",
        "-B",
        # -B suppresses writes but still reads submitted bytecode. Keep
        # cached imports outside the candidate tree for source benchmarks.
        *(
            ["-X", f"pycache_prefix={scratch / 'imports'}"]
            if name in ("D11", "D12")
            else []
        ),
        str(checks / "check.py"),
        name,
        str(root),
    ]
    env = {
        "PATH": "/usr/bin:/bin",
        "HOME": str(scratch),
        "TMPDIR": str(scratch),
        "LANG": "en_US.UTF-8",
    }
    with tempfile.TemporaryFile() as log:
        process = subprocess.Popen(
            command,
            cwd=root,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=True,
        )
        timeout = False
        try:
            process.wait(timeout=90)
        except subprocess.TimeoutExpired:
            timeout = True
        finally:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            code = process.wait()
        log.seek(0)
        data = log.read(1024 * 1024 + 1)
    valid = (
        code == 0
        and not timeout
        and len(data) <= 1024 * 1024
        and data.splitlines()[-1:] == [f"{name} behavioral probe passed".encode()]
    )
    return {"exit": code, "timeout": timeout, "behavior": valid}, data


def grade(directory):
    result = json.loads((directory / "result.json").read_text())
    name = result["task"]
    if name not in PROBES:
        raise ValueError("no automated Python probe for this task")
    task = practice.TASKS[name]
    if len(task["turns"]) != 1 or len(result["turns"]) != 1:
        raise ValueError("expected one recorded turn")
    turn = directory / "turn-1"
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp).resolve()
        root = scratch / "workspace"
        practice.prepare(task, root)
        files, _ = snapshot(root)
        if files != json.loads((directory / "initial.json").read_text()):
            raise ValueError("initial worktree mismatch")
        overlay(root, turn)
        checked, log = run_probe(name, root, scratch)
    (directory / "behavior.log").write_bytes(log)
    checked.update(
        probe=sha(practice.HERE / "check.py"), delta=sha(turn / "delta.json")
    )
    save(directory / "behavior.json", checked)
    return checked


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("attempt", type=Path)
    args = ap.parse_args()
    os.umask(0o077)
    print(json.dumps(grade(args.attempt.resolve())))
