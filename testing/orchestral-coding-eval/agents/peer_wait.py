"""Observe default shell completion with no client-specific wait instructions."""

import http.server
import json
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from exercises import HERE, save, sha
from native import client, environment, sandbox
from packaged_wait import LONG_FAILURE
from peer_continuity import MODEL, shell
from peer_replay import reply


class Observe(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        s = self.server
        try:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert body["model"] == MODEL
            n = len(s.rows)
            assert n < 2
            actions = []
            if n == 0:
                actions = shell(s, LONG_FAILURE)
                assert actions[0][0] in {t.get("name") for t in body["tools"]}
                s.start = time.monotonic()
                s.rows.append({"tool": actions[0][0]})
            else:
                [out] = [
                    x for x in body["input"] if x.get("type") == "function_call_output"
                ]
                assert out["call_id"] == "call_0_0"
                s.rows.append(
                    {
                        "ms": round(1000 * (time.monotonic() - s.start)),
                        "output": out["output"],
                    }
                )
            response, events = reply(MODEL, n, actions, "Observed.")
            stream = body.get("stream")
            data = (
                "".join(
                    f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                )
                + "data: [DONE]\n\n"
                if stream
                else json.dumps(response)
            ).encode()
            self.send_response(200)
            self.send_header(
                "Content-Type", "text/event-stream" if stream else "application/json"
            )
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (AssertionError, KeyError, TypeError, ValueError, OSError) as e:
            s.error = e
            self.send_error(400)


def trial(job):
    tools, rep, peer = job
    with (
        tempfile.TemporaryDirectory() as d,
        http.server.HTTPServer(("127.0.0.1", 0), Observe) as server,
    ):
        base = Path(d).resolve()
        home, root, scratch = [base / k for k in ("home", "project", "tmp")]
        for path in (home, root, scratch):
            path.mkdir()
        server.peer = peer
        server.rows = []
        server.error = None
        cfg = home / "local.yaml"
        cfg.write_bytes(
            (tools["orch"].parent / "configs/orchestral.cli.yaml").read_bytes()
        )
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        cmd = client(
            peer,
            tools[peer],
            home,
            f"http://127.0.0.1:{server.server_port}/v1",
            cfg,
            "wait",
            "Observe the command result.",
            MODEL,
            False,
            env,
            2048,
        )
        if peer != "orch":
            cmd = sandbox(
                cmd, home, root, server.server_port, tools, scratch, base / "evidence"
            )
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            r = subprocess.run(
                cmd,
                cwd=root,
                env=env,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=75,
                check=False,
            )
        finally:
            server.shutdown()
            thread.join()
        if server.error:
            raise server.error
        marker = root / "count"
        return {
            "peer": peer,
            "rep": rep,
            "cli_exit": r.returncode,
            "writes": marker.read_bytes().count(b"x") if marker.exists() else 0,
            "requests": server.rows,
        }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    cfg, cli, out = map(Path, sys.argv[1:])
    settings = json.loads(cfg.read_bytes())
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    tools["orch"] = cli.resolve(strict=True)
    peers = ("orch", "pi", "opencode")
    plan = json.loads((HERE.parent / "reports/2026-12-26-service.json").read_bytes())[
        "clients"
    ]
    for k in peers:
        assert sha(tools[k]) == plan[k]["sha256"]
    jobs = [(tools, n, p) for n in range(1, 6) for p in peers]
    with ThreadPoolExecutor(max_workers=9) as pool:
        rows = list(pool.map(trial, jobs))
    save(
        out,
        {
            "scope": "Fixed local replies. Default wait settings, no early yield. One tool action, no follow-up if still running. No latency ranking, stage or live credit.",
            "clients": plan,
            "command": LONG_FAILURE,
            "drivers": {
                k: sha(HERE / k)
                for k in (
                    "peer_wait.py",
                    "peer_continuity.py",
                    "peer_replay.py",
                    "native.py",
                    "packaged_wait.py",
                )
            },
            "rows": rows,
        },
    )
