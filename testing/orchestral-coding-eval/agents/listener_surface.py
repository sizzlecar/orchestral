"""Offline macOS probe for local socket binding and pre-command model visibility."""

import http.server
import json
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from edit_capture import Capture
from exercises import save, sha
from meter import digest
from native import client, environment
from poll_choice import MODEL, OUTPUT

CHECK = """python3 -c 'import socket
s = socket.socket()
try:
    s.bind(("127.0.0.1",0))
except PermissionError:
    print("LOOPBACK_BIND_DENIED")
    raise SystemExit(17)
else:
    print("LOOPBACK_BIND_OK")
finally:
    s.close()'"""


def probe(root):
    settings = json.loads((root / "orch.settings.json").read_bytes())
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    config = root / "jobs/agent-config.yaml"
    assert sha(tools["orch"]) == settings["identities"]["orch"]["sha256"]
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Capture) as server,
    ):
        home, project, scratch = [
            Path(tmp).resolve() / n for n in ("home", "project", "scratch")
        ]
        for d in (home, project, scratch):
            d.mkdir()
        env = environment(home, project, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        cli = client(
            "orch",
            tools["orch"],
            home,
            f"http://127.0.0.1:{server.server_port}/v1",
            config.resolve(),
            "probe",
            "Check the local environment.",
            MODEL,
            False,
            env,
            OUTPUT,
        )
        server.seen = []
        server.script = [[("exec_command", json.dumps({"cmd": CHECK}))]]
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            subprocess.run(
                cli,
                env=env,
                cwd=project,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=20,
                check=True,
            )
        finally:
            server.shutdown()
            thread.join()
        first, second = server.seen
        (tool,) = [x for x in first["tools"] if x["name"] == "exec_command"]
        receipt = second["input"][-1]["output"]
        assert "macos_seatbelt" in receipt and "LOOPBACK_BIND_DENIED" in receipt
        assert json.loads(receipt.splitlines()[0])["result"]["exit_code"] == 17
        return {
            "config": sha(config),
            "cli": sha(tools["orch"]),
            "driver": sha(Path(__file__)),
            "schema": digest(json.dumps(tool, sort_keys=True)),
            "description": tool["description"],
            "system_mentions": [
                w
                for w in ("network", "localhost", "loopback", "listener")
                if w in first["input"][0]["content"].lower()
            ],
            "operation": "Bind 127.0.0.1:0 and close, no listen or remote connections",
            "sandbox": "macos_seatbelt",
            "exit": 17,
            "bind_denied": True,
        }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[2]), probe(Path(sys.argv[1])))
