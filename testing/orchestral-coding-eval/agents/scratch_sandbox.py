"""macOS shell scratch-space controls. No proposed model commands are evaluated."""

import http.server
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from archive_continuity import Fixture
from exercise_receipts import read
from exercises import save, sha

MODES = {
    "default": "mktemp -d",
    "explicit": 'mktemp -d "$TMPDIR/XXXXXX"',
    "flag": 'mktemp -d -p "$TMPDIR"',
}


def invoke(cli, mode):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server,
    ):
        base = Path(tmp).resolve()
        work = base / "project"
        work.mkdir()
        server.capacity = 131072
        server.error = None
        requests = []
        cmd = (
            "set -eu; d=$("
            + MODES[mode]
            + '); test -d "$d"; case "$d" in "$TMPDIR"/*) ;; *) rmdir "$d"; exit 91;; esac; printf ok > "$d/probe"; cat "$d/probe"; rm "$d/probe"; rmdir "$d"'
        )

        def decide(body):
            requests.append(body)
            if len(requests) == 1:
                return "exec_command", {"cmd": cmd, "wait_mode": "completion"}
            assert len(requests) == 2
            return "Done."

        server.decide = decide
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            proc = subprocess.run(
                [
                    cli,
                    "--config",
                    cli.parent / "configs/orchestral.cli.yaml",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--session-id",
                    "temporary",
                    "--no-skills",
                    "--no-mcp",
                    "Check the temp directory.",
                ],
                cwd=work,
                env={
                    "HOME": str(base),
                    "TMPDIR": str(base),
                    "OPENAI_API_KEY": "offline",
                    "ORCHESTRAL_HOME": str(base / "config"),
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                },
                capture_output=True,
                timeout=15,
                check=False,
            )
        finally:
            server.shutdown()
            thread.join()
        assert server.error is None and proc.returncode == 0 and len(requests) == 2, (
            proc.stderr[-350:]
        )
        (session,) = base.rglob("session-*.json")
        (exchange,) = [
            r["payload"]
            for r in read(session)
            if r["payload"]["type"] == "tool_exchange_committed"
        ]
        (call,) = [
            c for c in exchange["assistant"]["content"] if c["type"] == "tool_call"
        ]
        (reply,) = exchange["tool"]["content"]
        assert call["arguments"]["cmd"] == cmd and call["call_id"] == reply["call_id"]
        result = reply["result"]
        assert not any(p.name != ".orchestral" for p in work.iterdir())
        success = (
            result["exit_code"] == 0
            and result["stdout"] == "ok"
            and not result["stderr"]
        )
        denied = (
            result["exit_code"] == 1
            and "mktemp:" in result["stderr"]
            and "Operation not permitted" in result["stderr"]
        )
        assert success or denied, result
        return {
            "mode": mode,
            "exit": result["exit_code"],
            "sandbox_denial": denied,
            "private_write_read_and_remove": success,
        }


if __name__ == "__main__":
    if not __debug__ or sys.platform != "darwin":
        raise RuntimeError("macOS and assertions required")
    cli, out = map(Path, sys.argv[1:])
    assert not out.exists()
    rows = [invoke(cli.resolve(), mode) for i in range(5) for mode in MODES]
    print(
        {
            k: sum(r["private_write_read_and_remove"] for r in rows if r["mode"] == k)
            for k in MODES
        }
    )
    save(
        out,
        {
            "driver": sha(Path(__file__)),
            "cli": sha(cli),
            "modes": MODES,
            "results": rows,
        },
    )
