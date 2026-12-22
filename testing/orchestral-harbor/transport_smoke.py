"""Offline native client check in a task image with a loopback-only Responses service."""

import argparse
import http.server
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

AGENTS = Path(__file__).resolve().parents[1] / "orchestral-coding-eval" / "agents"
sys.path.insert(0, str(AGENTS))
from native import client
from peer_replay import reply

PROMPT = "Read probe.txt and report the marker it contains."
MODEL = "gpt-6-luna"
PORT = 8191


class Probe(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        state = self.server
        state.calls += 1
        name = state.client
        action = "file_read" if name == "orch" else "read"
        param = "filePath" if name == "opencode" else "path"
        offered = {tool.get("name") for tool in body.get("tools", [])}
        outputs = [
            item.get("output")
            for item in body.get("input", [])
            if item.get("type") == "function_call_output"
        ]
        if (
            self.path != "/v1/responses"
            or state.calls > 2
            or body.get("model") != MODEL
            or PROMPT not in json.dumps(body["input"])
            or action not in offered
            or (state.calls == 2 and state.marker not in json.dumps(outputs))
        ):
            return self.send_error(400)
        calls = [(action, json.dumps({param: "probe.txt"}))] if state.calls == 1 else []
        response, events = reply(MODEL, state.calls, calls, f"FINISHED-{state.marker}")
        if body.get("stream"):
            data = (
                "".join(
                    f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                )
                + "data: [DONE]\n\n"
            ).encode()
            content = "text/event-stream"
        else:
            data, content = json.dumps(response).encode(), "application/json"
        self.send_response(200)
        self.send_header("Content-Type", content)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
        print(f"SENT {state.calls}", flush=True)


def serve(name, marker):
    with http.server.HTTPServer(("127.0.0.1", PORT), Probe) as server:
        server.client, server.marker, server.calls = name, marker, 0
        print("READY", flush=True)
        server.serve_forever()


def docker(*args, timeout=20, check=True):
    return subprocess.run(
        ["docker", *args],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=check,
        stdin=subprocess.DEVNULL,
    )


def trial(clients, image, python_image, name, binary):
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        home, root = base / "home", base / "workspace"
        home.mkdir()
        root.mkdir()
        marker = uuid.uuid4().hex
        (root / "probe.txt").write_text(marker)
        env = {
            "HOME": str(home),
            "OPENAI_API_KEY": "local-fixture",
            "ORCHESTRAL_HOME": str(home),
            "PATH": "/opt/clients/node_modules/node-linux-arm64/bin:/usr/local/bin:/usr/bin:/bin",
        }
        cmd = client(
            name,
            "/opt/clients/" + binary,
            home,
            f"http://127.0.0.1:{PORT}/v1",
            None,
            str(uuid.uuid4()),
            PROMPT,
            MODEL,
            False,
            env,
            4096,
        )
        if name == "orch":
            del cmd[1:3]
        common = [
            "--pull=never",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--tmpfs",
            "/tmp:rw,size=128m",
        ]
        server_id = docker(
            "run",
            "-d",
            "--network=none",
            *common,
            "--mount",
            f"type=bind,src={Path(__file__).resolve()},dst=/testing/orchestral-harbor/probe.py,readonly",
            "--mount",
            f"type=bind,src={AGENTS},dst=/testing/orchestral-coding-eval/agents,readonly",
            "--entrypoint",
            "/usr/local/bin/python",
            python_image,
            "-B",
            "/testing/orchestral-harbor/probe.py",
            "serve",
            name,
            marker,
        ).stdout.strip()
        agent = "orch-smoke-" + uuid.uuid4().hex
        try:
            for _ in range(25):
                if docker("logs", server_id).stdout.strip() == "READY":
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError(docker("logs", server_id).stderr[-500:])
            run = docker(
                "run",
                "--rm",
                "--name",
                agent,
                "--network=container:" + server_id,
                *common,
                "--mount",
                f"type=bind,src={clients},dst=/opt/clients,readonly",
                "--mount",
                f"type=bind,src={base},dst={base}",
                "-w",
                str(root),
                *[item for k, v in env.items() for item in ("-e", f"{k}={v}")],
                "--entrypoint",
                cmd[0],
                image,
                *cmd[1:],
                check=False,
                timeout=35,
            )
            logs = docker("logs", server_id).stdout.splitlines()
            ok = (
                run.returncode == 0
                and f"FINISHED-{marker}" in run.stdout
                and logs == ["READY", "SENT 1", "SENT 2"]
            )
            return {
                "client": name,
                "image": image,
                "exit": run.returncode,
                "exchange": ok,
                "server": logs,
                "error": None if ok else run.stderr[-340:],
            }
        finally:
            docker("rm", "-f", agent, server_id, check=False)


def main():
    from client_smoke import BINARIES

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("clients", type=Path)
    parser.add_argument("python_image")
    parser.add_argument("images", nargs="+")
    args = parser.parse_args()
    ok = True
    for image in args.images:
        for name, binary in BINARIES.items():
            result = trial(
                args.clients.resolve(), image, args.python_image, name, binary
            )
            print(json.dumps(result), flush=True)
            ok &= result["exchange"]
    return 0 if ok else 1


if __name__ == "__main__":
    if sys.argv[1:2] == ["serve"]:
        serve(sys.argv[2], sys.argv[3])
    else:
        sys.exit(main())
