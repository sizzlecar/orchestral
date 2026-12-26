"""Local timed check for long noninteractive commands. No live model or network service."""

import argparse
import hashlib
import http.server
import itertools
import json
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from archive_continuity import Fixture, last

COMMAND = "printf x >> count; printf started; sleep 36; printf finished"
FAILURE = "printf x >> count; printf started; sleep 3; printf finished; exit 7"
LONG_FAILURE = "printf x >> count; printf started; sleep 34; printf finished; exit 7"
ARMS = ("0.5.0", "0.6.0")


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def exercise(job):
    arm, binary, mode, rep = job
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server,
    ):
        root = Path(tmp).resolve()
        replies = []
        output = []
        session = None
        schema = {}
        failure = mode.startswith("failure")

        def decide(body):
            nonlocal session
            replies.append(time.monotonic_ns())
            assert len(replies) <= 6
            if len(replies) == 1:
                (tool,) = [
                    t["function"]
                    for t in body["tools"]
                    if t["function"]["name"] == "exec_command"
                ]
                schema.update(tool["parameters"]["properties"])
                args = {"cmd": FAILURE if failure else COMMAND}
                if mode == "failure_250ms":
                    args.update(cmd=LONG_FAILURE, yield_time_ms=250)
                if mode == "failure_1s":
                    args["yield_time_ms"] = 1000
                if mode == "early":
                    args["yield_time_ms"] = 20
                return "exec_command", args
            envelope = last(body)
            assert failure or not envelope.get("is_error")
            r = envelope["result"]
            output.append(r.get("stdout", ""))
            if r.get("alive"):
                assert "exit_code" not in r or r["exit_code"] is None
                if session is None:
                    session = r["session_id"]
                assert (
                    type(session) is int and session > 0 and session == r["session_id"]
                )
                return "write_stdin", {"session_id": session, "chars": ""}
            assert (
                r["exit_code"] == (7 if failure else 0)
                and "".join(output) == "startedfinished"
            ), r
            return "Done."

        server.capacity = 131072
        server.decide = decide
        server.error = None
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            run = subprocess.run(
                [
                    binary,
                    "--no-mcp",
                    "--no-skills",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "Check command",
                ],
                cwd=root,
                env={
                    "HOME": tmp,
                    "TMPDIR": tmp,
                    "ORCHESTRAL_HOME": str(root / "config"),
                    "PATH": "/usr/bin:/bin",
                    "OPENAI_API_KEY": "offline",
                },
                timeout=80,
                capture_output=True,
                text=True,
                check=False,
            )
            if server.error:
                raise server.error
            assert run.returncode == 0 and run.stdout.strip() == "Done.", run.stderr
            assert (root / "count").read_text() == "x"
            return {
                "arm": arm,
                "mode": mode,
                "repetition": rep,
                "requests": len(replies),
                "polls": len(replies) - 2,
                "between_requests_ms": [
                    round((y - x) / 1e6) for x, y in itertools.pairwise(replies)
                ],
                "output": output,
                "exit": 7 if failure else 0,
                "launch_fields": sorted(schema),
                "writes": 1,
            }
        finally:
            server.shutdown()
            thread.join()


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("old", type=Path)
    parser.add_argument("new", type=Path)
    parser.add_argument(
        "--long-failure",
        action="store_true",
        help="Run only the 34 second command with 250 ms initial wait and exit 7",
    )
    args = parser.parse_args()
    binaries = [p.resolve(strict=True) for p in (args.old, args.new)]
    for version, binary in zip(ARMS, binaries, strict=True):
        assert (
            subprocess.check_output([binary, "--version"], text=True).strip()
            == f"orchestral {version}"
        )
    modes = (
        ("failure_250ms",)
        if args.long_failure
        else ("failure_default", "failure_1s", "default", "early")
    )
    jobs = [
        (arm, binary, mode, rep)
        for mode in modes
        for rep in range(1, 6)
        for arm, binary in zip(ARMS, binaries, strict=True)
    ]
    with ThreadPoolExecutor(max_workers=10) as pool:
        rows = list(pool.map(exercise, jobs))
    print(
        json.dumps(
            {
                "scope": "C03 supplement. Fixed replies, 34 s command, early return at 250 ms, exit 7. No live model or peer credit."
                if args.long_failure
                else "Fixed replies, 36 s command, early return at 20 ms or default, plus a 3 s nonzero exit at 1000 ms or default. Empty polls. No claim about live model choices.",
                "binaries": list(map(sha, binaries)),
                "driver": sha(Path(__file__)),
                "fixture": sha(Path(__file__).with_name("archive_continuity.py")),
                **(
                    {"failure": LONG_FAILURE}
                    if args.long_failure
                    else {"command": COMMAND, "failure": FAILURE}
                ),
                "rows": rows,
            },
            indent=2,
        )
    )
    for row in rows:
        expected = (
            (2 if row["arm"] == ARMS[0] else 1)
            if row["mode"] in ("early", "failure_250ms")
            else 0
        )
        if row["mode"] == "failure_1s":
            expected = 1
        if row["arm"] == ARMS[0]:
            assert "yield_time_ms" in row["launch_fields"]
        else:
            assert (
                "yield_time_ms" not in row["launch_fields"]
                and "session" in row["launch_fields"]
            )
        assert row["polls"] == expected and row["requests"] == 2 + expected, row


if __name__ == "__main__":
    main()
