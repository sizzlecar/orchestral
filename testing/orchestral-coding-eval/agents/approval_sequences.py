"""Workspace approval behavior for compound shell commands."""

import http.server
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from archive_continuity import Fixture, last
from exercises import save, sha

MODES = {
    "single": "rmdir unused-directory",
    "multiline": "printf started > marker\nrmdir unused-directory",
    "chained": "printf started > marker&&rmdir unused-directory",
    "normal": "printf started > marker\nprintf done",
    "quoted": "printf started > marker;printf '%s' 'rmdir unused-directory'",
}


def invoke(cli, config, mode):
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
        cmd = MODES[mode]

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
                    config,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--session-id",
                    "temporary",
                    "--permissions",
                    "auto",
                    "--input-mode",
                    "none",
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
        assert server.error is None and proc.returncode == 0 and len(requests) == 2
        feedback = last(requests[-1])
        denied = feedback["result"].get("code") == "approval_denied"
        assert denied == ("Approval denied" in proc.stderr.decode())
        marker = work / "marker"
        if marker.exists():
            assert marker.read_bytes() == b"started"
        return {
            "case": mode,
            "exit": feedback["result"].get("exit_code"),
            "marker": marker.exists(),
            "denied": denied,
        }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    cli, cfg, out = map(Path, sys.argv[1:])
    assert not out.exists()
    rows = [
        invoke(cli.resolve(), cfg.resolve(), mode) for _ in range(3) for mode in MODES
    ]
    assert rows[:5] * 3 == rows
    print(rows[:5])
    save(
        out,
        {
            "driver": sha(Path(__file__)),
            "cli": sha(cli),
            "config": sha(cfg),
            "modes": MODES,
            "rows": rows,
        },
    )
