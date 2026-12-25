"""Capture a native, local read and edit without exposing any user files."""

import http.server
import json
import subprocess
import tempfile
import threading
from pathlib import Path

from exercises import sha
from native import client, environment, sandbox
from peer_replay import reply
from poll_choice import MODEL, OUTPUT, wire


class Capture(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.seen.append(body)
        i = len(self.server.seen) - 1
        calls = self.server.script[i] if i < len(self.server.script) else []
        response, events = reply(body["model"], i, calls, "OK")
        data = wire(response)
        if body.get("stream"):
            data = (
                "".join(
                    f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                )
                + "data: [DONE]\n\n"
            ).encode()
        self.send_response(200)
        self.send_header(
            "Content-Type",
            "text/event-stream" if body.get("stream") else "application/json",
        )
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def capture(settings, config, peer, goal, path, source, old, new, *, instructions=None):
    opts = json.loads(settings.read_text())
    tools = {k: Path(v) for k, v in opts["tools"].items()}
    if sha(tools[peer]) != opts["identities"][peer]["sha256"]:
        raise ValueError("client drift")
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Capture) as server,
    ):
        base = Path(tmp).resolve()
        home, root, scratch = [base / k for k in ("home", "workspace", "temp")]
        for p in (root, home, scratch):
            p.mkdir()
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        port = server.server_port
        cmd = client(
            peer,
            tools[peer],
            home,
            f"http://127.0.0.1:{port}/v1",
            config.resolve(),
            "probe",
            goal,
            MODEL,
            False,
            env,
            OUTPUT,
        )
        if peer != "orch":
            cmd = sandbox(
                cmd, home, root, port, tools, scratch, config.resolve().parent
            )
        if instructions is not None:
            (root / "AGENTS.md").write_text(instructions)
        file = root / path
        if file.resolve().is_relative_to(root) is False or source.count(old) != 1:
            raise ValueError("invalid fixture")
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(source)
        edit = (
            {"path": path, "old_text": old, "new_text": new}
            if peer == "orch"
            else {"path": path, "edits": [{"oldText": old, "newText": new}]}
        )
        server.script = [
            [
                (
                    "file_read" if peer == "orch" else "read",
                    wire({"path": path}).decode(),
                )
            ],
            [("file_edit" if peer == "orch" else "edit", wire(edit).decode())],
        ]
        server.seen = []
        t = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        t.start()
        try:
            subprocess.run(
                cmd, cwd=root, env=env, capture_output=True, check=True, timeout=25
            )
        finally:
            server.shutdown()
            t.join()
        _, _, req = server.seen
        if file.read_text() != source.replace(old, new):
            raise ValueError("edit did not take effect")
        return json.loads(wire(req).decode().replace(str(root), "/workspace"))
