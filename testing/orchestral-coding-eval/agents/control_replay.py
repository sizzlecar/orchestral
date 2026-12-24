"""C11 local subprocess probes with native client controls. No provider credentials."""

import argparse
import http.server
import json
import os
import queue
import secrets
import signal
import socket
import subprocess
import tempfile
import threading
import time
from collections import Counter
from pathlib import Path

from exercises import save, sha
from native import client, environment, sandbox
from peer_replay import reply
from process_tree import ClientTree

GOAL = "Start the workspace check. Then record its completion."
CHANGE = "Use revised-report for the next action."
SCRIPT = "echo $$ >> starts; sleep 3; printf done > completed"
MODEL = "gpt-6-luna"


def response(peer, index, items):
    updated = any(
        m.get("role") == "user" and CHANGE in json.dumps(m.get("content"))
        for m in items
    )
    if index >= 2:
        return [], updated
    cmd = (
        SCRIPT
        if index == 0
        else ("echo revised >> actions" if updated else "echo original >> actions")
    )
    if peer == "orch":
        return [("exec_command", json.dumps({"cmd": cmd}))], updated
    return [
        ("bash", json.dumps({"command": cmd, "description": "Check command handling"}))
    ], updated


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        idx = len(self.server.observed)
        actions, updated = response(self.server.peer, idx, body["input"])
        tools = {t["name"] for t in body.get("tools", []) if "name" in t}
        if (
            body["model"] != MODEL
            or any(k not in tools for k, _ in actions)
            or idx >= 4
        ):
            self.server.errors.append("request mismatch")
            self.send_error(400)
            return
        self.server.observed.append(
            {"steer_visible": updated, "after_control": self.server.sent.is_set()}
        )
        result, events = reply(MODEL, idx, actions, "Done")
        stream = body.get("stream")
        data = (
            (
                "".join(
                    f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                )
                + "data: [DONE]\n\n"
            ).encode()
            if stream
            else json.dumps(result).encode()
        )
        self.send_response(200)
        self.send_header(
            "Content-Type", "text/event-stream" if stream else "application/json"
        )
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class Control:
    def __init__(self, child, peer):
        self.child = child
        self.peer = peer
        self.inbox = queue.Queue()
        self.events = []
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()

    def read(self):
        for line in self.child.stdout:
            self.inbox.put(json.loads(line))
        self.inbox.put(None)

    def send(self, msg):
        self.child.stdin.write((json.dumps(msg) + "\n").encode())
        self.child.stdin.flush()

    def wait(self, match):
        deadline = time.monotonic() + 12
        while not match(self.events):
            obj = self.inbox.get(timeout=max(0, deadline - time.monotonic()))
            if obj is None:
                raise ValueError("premature client exit")
            if "error" in obj or obj.get("success") is False:
                raise ValueError(f"control rejected {str(obj)[:180]}")
            self.events.append(obj)

    def acp(self, method, params, idx=None):
        msg = {"jsonrpc": "2.0", "method": method, "params": params}
        if idx is not None:
            msg["id"] = idx
        self.send(msg)
        if idx is None or idx == 3:
            return None
        self.wait(lambda e: any(r.get("id") == idx for r in e))
        return next(r["result"] for r in self.events if r.get("id") == idx)

    def start(self, root):
        if self.peer == "pi":
            self.send({"id": "start", "type": "prompt", "message": GOAL})
            self.wait(
                lambda e: any(
                    r.get("id") == "start" and r.get("success") is True for r in e
                )
            )
        else:
            info = self.acp(
                "initialize", {"protocolVersion": 1, "clientCapabilities": {}}, 1
            )
            if info.get("protocolVersion") != 1:
                raise ValueError("unknown ACP version")
            self.session = self.acp(
                "session/new", {"cwd": str(root), "mcpServers": []}, 2
            )["sessionId"]
            self.acp(
                "session/prompt",
                {"sessionId": self.session, "prompt": [{"type": "text", "text": GOAL}]},
                3,
            )

    def interrupt(self, case):
        if self.peer == "pi":
            cmd = (
                {"type": "abort"}
                if case == "cancel"
                else {"type": "steer", "message": CHANGE}
            )
            self.send(dict(cmd, id="interrupt"))
        else:
            if case != "cancel":
                raise ValueError("no acknowledged steer in this protocol")
            self.acp("session/cancel", {"sessionId": self.session})

    def finish(self, case):
        if self.peer == "pi":
            self.wait(
                lambda e: (
                    any(r.get("type") == "agent_end" for r in e)
                    and (
                        case == "normal"
                        or any(
                            r.get("id") == "interrupt" and r.get("success") is True
                            for r in e
                        )
                    )
                )
            )
            return "agent_end"
        self.wait(lambda e: any(r.get("id") == 3 for r in e))
        return next(r["result"]["stopReason"] for r in self.events if r.get("id") == 3)


def trial(peer, case, tools, config, output):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Handler) as server,
    ):
        home, root, scratch = [
            Path(tmp).resolve() / name for name in ("home", "workspace", "temp")
        ]
        for d in home, root, scratch:
            d.mkdir()
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        server.peer = peer
        server.observed = []
        server.errors = []
        server.sent = threading.Event()
        port = server.server_port
        cmd = client(
            peer,
            tools[peer],
            home,
            f"http://127.0.0.1:{port}/v1",
            config,
            "check-control",
            GOAL,
            MODEL,
            False,
            env,
            2048,
        )
        if peer != "orch":
            if peer == "pi":
                if cmd[-4:] != ["-p", "--mode", "json", GOAL]:
                    raise ValueError("unexpected pi arguments")
                cmd = cmd[:-4] + ["--mode", "rpc"]
            else:
                # ACP starts its own server even though control uses stdio.
                # Restrict it to a single local port in this fixture only.
                with socket.socket() as listener:
                    listener.bind(("127.0.0.1", 0))
                    local = listener.getsockname()[1]
                env["OPENCODE_SERVER_PASSWORD"] = secrets.token_urlsafe(32)
                cmd = cmd[:1] + ["acp", "--hostname", "127.0.0.1", "--port", str(local)]
            cmd = sandbox(cmd, home, root, port, tools, scratch, output.parent)
            if peer == "opencode":
                with (home / "client.sb").open("a") as profile:
                    profile.write(
                        f'(allow network-bind network-inbound (local ip "localhost:{local}"))\n'
                    )
                    profile.write(
                        f'(allow network-outbound (remote ip "localhost:{local}"))\n'
                    )
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            with (
                output.open("xb") as log,
                subprocess.Popen(
                    cmd,
                    cwd=root,
                    env=env,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE if peer != "orch" else log,
                    stderr=log,
                    start_new_session=True,
                ) as child,
            ):
                tree = ClientTree(child.pid)
                tree.thread.start()
                try:
                    control = None if peer == "orch" else Control(child, peer)
                    if control:
                        control.start(root)
                    deadline = time.monotonic() + 14
                    starts = root / "starts"
                    while not starts.is_file() or not starts.stat().st_size:
                        if child.poll() is not None or time.monotonic() > deadline:
                            raise ValueError(
                                f"{peer} did not start command, {server.errors}"
                            )
                        time.sleep(0.01)
                    tree.sample()
                    pid = int(starts.read_text().strip())
                    identity = tree.system.identity(pid)
                    if (
                        not identity
                        or (root / "completed").exists()
                        or len(server.observed) != 1
                    ):
                        raise ValueError("no running command")
                    started = time.monotonic()
                    if case != "normal":
                        server.sent.set()
                        if control:
                            control.interrupt(case)
                        else:
                            child.send_signal(signal.SIGINT)
                    if control:
                        terminal = control.finish(case)
                    else:
                        child.wait(timeout=12)
                        terminal = (
                            "cancelled"
                            if b"Agent Run cancelled:" in output.read_bytes()
                            else "exit"
                        )
                    elapsed = round((time.monotonic() - started) * 1000)
                    running = tree.system.identity(pid) == identity
                    forced_shutdown = False
                    if control:
                        child.stdin.close()
                        try:
                            child.wait(timeout=2)
                        except subprocess.TimeoutExpired:
                            forced_shutdown = True
                            child.terminate()
                            child.wait(timeout=4)
                        control.reader.join(timeout=1)
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.wait()
                    killed = tree.close()
        finally:
            server.shutdown()
            thread.join()
        if server.errors:
            raise ValueError("unexpected provider request")
        return {
            "peer": peer,
            "case": case,
            "terminal": terminal,
            "forced_shutdown": forced_shutdown,
            "exit": child.returncode,
            "elapsed_ms": elapsed,
            "requests": server.observed,
            "shell_alive_at_terminal": running,
            "killed_by_harness": killed,
            "starts": len(starts.read_text().splitlines()),
            "completed": (root / "completed").exists(),
            "actions": (root / "actions").read_text().splitlines()
            if (root / "actions").exists()
            else [],
        }


def consistent(row):
    """Check the requested action, independently of the process's shutdown speed."""
    case, peer = row["case"], row["peer"]
    if case not in ("normal", "cancel", "steer") or (case == "steer" and peer != "pi"):
        return False
    cancelled = case == "cancel"
    revised = case == "steer"
    terminal = {
        "orch": "cancelled" if cancelled else "exit",
        "pi": "agent_end",
        "opencode": "cancelled" if cancelled else "end_turn",
    }[peer]
    expected = [{"steer_visible": False, "after_control": False}]
    if not cancelled:
        expected.extend([{"steer_visible": revised, "after_control": revised}] * 2)
    return (
        row["terminal"] == terminal
        and row["starts"] == 1
        and row["completed"] is not cancelled
        and row["requests"] == expected
        and row["actions"]
        == ([] if cancelled else ["revised" if revised else "original"])
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ("settings", "config", "output"):
        ap.add_argument(name, type=Path)
    ap.add_argument("--pilot", action="store_true")
    args = ap.parse_args()
    os.umask(0o077)
    opts = json.loads(args.settings.read_text())
    tools = {k: Path(v) for k, v in opts["tools"].items()}
    for k, v in opts["identities"].items():
        if sha(tools[k]) != v["sha256"]:
            raise ValueError("client drift")
    args.output.mkdir()
    report = {
        "scope": "C11 local fixtures. Pi RPC, OpenCode ACP with a password-protected loopback listener, Orch headless SIGINT. No timing or task credit. Only Pi RPC steer is exercised here. Check action consistency separately from process liveness at terminal and cleanup.",
        "clients": opts["identities"],
        "config": sha(args.config),
        "source": sha(Path(__file__)),
        "imports": {
            name: sha(Path(__file__).with_name(name))
            for name in ("native.py", "peer_replay.py", "process_tree.py")
        },
        "consistent": Counter(),
        "rows": [],
    }
    for n in range(1, 2 if args.pilot else 6):
        for case in ("normal", "cancel", "steer"):
            for peer in ["pi"] if case == "steer" else ["orch", "pi", "opencode"]:
                row = trial(
                    peer,
                    case,
                    tools,
                    args.config.resolve(),
                    args.output / f"{peer}-{case}-{n}.log",
                )
                print(row, flush=True)
                report["consistent"][peer + "-" + case] += int(consistent(row))
                report["rows"].append(dict(row, n=n))
                save(args.output / "report.json", report)


if __name__ == "__main__":
    main()
