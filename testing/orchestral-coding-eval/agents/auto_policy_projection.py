"""Capture the first model-visible command descriptor without dispatching a tool."""

import http.server
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from archive_continuity import Fixture
from exercises import save, sha
from meter import digest

MODES = ("read-only", "auto", "full-access")
GUIDANCE = (
    "Use a new subdirectory of $TMPDIR for scratch work. The Host handles cleanup. "
    "Deletion commands such as rm require approval for the entire script. "
    "A denial makes the rest of this Run read-only."
)


def capture(binary, config, mode):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server,
    ):
        root = Path(tmp).resolve()
        work = root / "work"
        work.mkdir()
        descriptions = []

        def decide(body):
            descriptions.extend(
                t["function"]["description"]
                for t in body["tools"]
                if t["function"]["name"] == "exec_command"
            )
            return "Ready."

        server.capacity = 131072
        server.error = None
        server.decide = decide
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            proc = subprocess.run(
                [
                    binary,
                    "--config",
                    config,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--session-id",
                    "temporary",
                    "--input-mode",
                    "none",
                    "--permissions",
                    mode,
                    "--no-skills",
                    "--no-mcp",
                    "Say ready.",
                ],
                check=False,
                cwd=work,
                env={
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "OPENAI_API_KEY": "offline",
                    "ORCHESTRAL_HOME": str(root / "config"),
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                },
                timeout=20,
                capture_output=True,
            )
        finally:
            server.shutdown()
            thread.join()
        assert (
            server.error is None
            and proc.returncode == 0
            and proc.stdout.strip() == b"Ready."
        )
        (text,) = descriptions
        return text


def compare(old, new, config):
    result = {}
    for mode in MODES:
        before, after = (capture(exe, config, mode) for exe in (old, new))
        assert GUIDANCE not in before
        assert after.count(GUIDANCE) == int(mode == "auto")
        assert after.replace(" " + GUIDANCE, "") == before
        result[mode] = {
            "before": digest(before),
            "after": digest(after),
            "guidance": GUIDANCE in after,
        }
    return {
        "driver": sha(Path(__file__)),
        "binaries": [sha(old), sha(new)],
        "config": sha(config),
        "descriptions": result,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    old, new, config, out = map(Path, sys.argv[1:])
    assert not out.exists()
    save(out, compare(old.resolve(), new.resolve(), config.resolve()))
