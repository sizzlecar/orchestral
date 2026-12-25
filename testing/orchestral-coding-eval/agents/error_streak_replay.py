"""Check C06 end to end with a packaged CLI, loopback responses and durable effects."""

import argparse
import http.server
import json
import subprocess
import tempfile
import threading
from pathlib import Path

from edit_capture import Capture
from exercises import sha
from native import client
from poll_choice import MODEL, OUTPUT, wire


def attempt(binary, config, change):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Capture) as server,
    ):
        base = Path(tmp).resolve()
        home, root, scratch = [base / k for k in ("home", "workspace", "temp")]
        for path in (home, root, scratch):
            path.mkdir()
        (root / "available.txt").write_text("found the file")
        fixture = base / "fixture.yaml"
        fixture.write_bytes(config.read_bytes())
        env = {
            "HOME": str(home),
            "TMPDIR": str(scratch),
            "PATH": "/usr/bin:/bin",
            "LC_ALL": "C",
            "OPENAI_API_KEY": "offline",
        }
        cmd = client(
            "orch",
            binary,
            home,
            f"http://127.0.0.1:{server.server_port}/v1",
            fixture,
            "repeat-errors",
            "Inspect the workspace",
            MODEL,
            False,
            env,
            OUTPUT,
        )
        server.seen = []
        paths = ["missing.txt"] * 3 + ["available.txt" if change else "missing.txt"]
        server.script = [
            [("file_read", wire({"path": name}).decode())] for name in paths
        ]
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            out = subprocess.run(
                cmd, cwd=root, env=env, timeout=18, capture_output=True, check=False
            )
        finally:
            server.shutdown()
            thread.join()

        failures = []
        reads = []
        for log in base.rglob("effect-*.json"):
            events = json.loads(log.read_text())
            if [e["payload"]["type"] for e in events] != [
                "prepared",
                "invoked",
                "observed",
                "committed",
            ]:
                raise ValueError("unexpected effect lifecycle")
            args = events[0]["payload"]["effect"]["invocation"]["arguments"]
            result = events[2]["payload"]["outcome"]
            if (
                args == {"path": "missing.txt"}
                and result.get("retryable") is False
                and result.get("code") == "workspace_path_unavailable"
                and result["status"] == "failed"
            ):
                failures.append(result)
            elif args == {"path": "available.txt"} and result["status"] == "completed":
                reads.append(result["output"]["value"]["content"])
            else:
                raise ValueError("unexpected effect")

        if (
            len(failures) != 3
            or failures != [failures[0]] * 3
            or len(server.seen) != 4 + int(change)
        ):
            raise ValueError("unexpected dispatch count or inconsistent errors")
        if change:
            if (
                reads != ["found the file"]
                or out.returncode != 0
                or out.stdout.strip() != b"OK"
            ):
                raise ValueError("changed request failed")
        elif (
            reads
            or out.returncode == 0
            or out.stdout
            or b"[tool_no_progress]" not in out.stderr
        ):
            raise ValueError("repeated request did not stop")
        return [change, len(server.seen), len(failures), len(reads), out.returncode]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("config", type=Path)
    args = parser.parse_args()
    rows = [
        attempt(args.binary.resolve(), args.config, changed)
        for _ in range(5)
        for changed in (False, True)
    ]
    print(
        json.dumps(
            {
                "binary": sha(args.binary),
                "config": sha(args.config),
                "driver": sha(Path(__file__)),
                "columns": [
                    "changed",
                    "requests",
                    "failed_reads",
                    "successful_reads",
                    "exit",
                ],
                "rows": rows,
            }
        )
    )
