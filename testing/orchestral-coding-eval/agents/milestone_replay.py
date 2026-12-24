"""Test native long-task receipts against local scripted tool batches. No model calls."""

import argparse
import io
import json
import subprocess
import tempfile
import threading
from pathlib import Path
from unittest.mock import patch

import yaml

from action_trace import load
from exercises import archive_sessions, practice, save, sha, snapshot
from long_progress import POINTS, export
from meter import Meter
from native import CLIENTS, client, environment, sandbox
from peer_replay import reply
from score import calls_in_order
from session import record_session
from workspace_trace import Milestones


def batch(peer, i):
    items = []
    for n in range(i * 10 + 1, min(102, i * 10 + 11)):
        if n in (*POINTS, 101):
            cmd = f"printf {n} > stage.txt"
            if peer == "orch":
                items.append(("exec_command", json.dumps({"cmd": cmd})))
            else:
                items.append(
                    (
                        "bash",
                        json.dumps({"command": cmd, "description": "Record stage"}),
                    )
                )
        else:
            key = "filePath" if peer == "opencode" else "path"
            items.append(
                (
                    "file_read" if peer == "orch" else "read",
                    json.dumps({key: f"note{n}.txt"}),
                )
            )
    return items


class Offline:
    status = 200
    length = None

    def __init__(self, peer, i):
        self.peer, self.i = peer, i

    def request(self, method, path, raw, headers):
        body = json.loads(raw)
        self.streaming = body.get("stream")
        self.response, self.events = reply(
            body["model"], self.i, batch(self.peer, self.i)
        )
        self.response["usage"]["input_tokens_details"] = {"cached_tokens": 0}

    def getresponse(self):
        return self

    def getheader(self, name, default=None):
        if name == "x-request-id":
            return f"local-{self.i}"
        return "text/event-stream" if self.streaming else default

    def read(self):
        return json.dumps(self.response).encode()

    def peek(self, size):
        # The meter samples the first body byte before consuming SSE or JSON.
        first = next(iter(self), b"") if self.streaming else self.read()
        return first[:size]

    def __iter__(self):
        for event in self.events:
            yield from io.BytesIO(
                f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode()
            )
        yield b"data: [DONE]\n\n"

    def close(self):
        pass


def run_client(
    server,
    peer,
    tools,
    home,
    root,
    scratch,
    config,
    prompt,
    logs,
    *,
    check,
    steps=None,
    session_id="replay",
):
    env = environment(home, root, tools, scratch)
    env["OPENAI_API_KEY"] = "local-fixture"
    port = server.server_port
    cmd = client(
        peer,
        tools[peer],
        home,
        f"http://127.0.0.1:{port}/v1",
        config,
        session_id,
        prompt,
        server.model,
        False,
        env,
        server.max_output,
        steps=steps,
    )
    if peer != "orch":
        cmd = sandbox(cmd, home, root, port, tools, scratch, logs.parent.parent)
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    )
    thread.start()
    try:
        with (
            (logs / "stdout.txt").open("wb") as out,
            (logs / "stderr.txt").open("wb") as err,
        ):
            return subprocess.run(
                cmd,
                cwd=root,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=err,
                timeout=90,
                check=check,
            )
    finally:
        server.shutdown()
        thread.join()


def trial(peer, tools, folder, config):
    prompt = "Read notes and record progress"
    model = "gpt-6-luna"
    state, logs = folder / "meter", folder / "turn-1"
    state.mkdir(parents=True)
    logs.mkdir()
    log = state / "turn-1.jsonl"
    counter = iter(range(96))

    def connection(*args, **kwargs):
        return Offline(peer, next(counter))

    with tempfile.TemporaryDirectory() as tmp:
        home, root, scratch = [
            Path(tmp).resolve() / item for item in ("home", "work", "scratch")
        ]
        for directory in (home, root, scratch):
            directory.mkdir()
        for n in range(1, 102):
            (root / f"note{n}.txt").write_text(f"note {n}\n")
        initial = snapshot(root)[0]
        save(folder / "initial.json", initial)
        with (
            patch("meter.http.client.HTTPSConnection", connection),
            Meter(
                0,
                "offline",
                model,
                log,
                state / "ledger.jsonl",
                2,
                (96, 4096),
                [prompt],
            ) as server,
        ):
            server.milestones = Milestones(root, state / "milestones", initial)
            run_client(
                server,
                peer,
                tools,
                home,
                root,
                scratch,
                config,
                prompt,
                logs,
                check=True,
            )
        record_session(state, peer, home, root, [prompt], "offline")
        archive_sessions(root, logs)
        if (root / "stage.txt").read_text() != "101":
            raise ValueError("last change missing")
    # The working tree no longer exists. Recover all three distinct versions.
    rows = calls_in_order(log)
    actions = load(folder, peer, 1)
    if (
        len(rows) != 12
        or not rows[-1].get("delivered")
        or any(a.error is not False for a in actions)
    ):
        raise ValueError("native replay failed")
    dest = folder / "checkpoints"
    result = export(folder, rows, actions, dest)
    for n in POINTS:
        if (dest / str(n) / "turn-1/files/stage.txt").read_text() != str(n):
            raise ValueError("checkpoint differs from expected stage")
    if result["results"] != 101:
        raise ValueError("incorrect tool result count")
    return {
        "client": peer,
        "binary": sha(tools[peer]),
        "local_requests": len(rows),
        **result,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("settings", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--clients", nargs="+", choices=CLIENTS, default=CLIENTS)
    args = parser.parse_args()
    options = json.loads(args.settings.read_text())
    tools = {k: Path(v) for k, v in options["tools"].items()}
    folder = args.output.resolve()
    folder.mkdir(mode=0o700)
    cfg = yaml.safe_load((practice.REPO / "configs/orchestral.cli.yaml").read_text())
    cfg["agent"].update(max_model_steps=96, max_tool_calls=288)
    cfg["tools"]["exec"]["allow_host_execution"] = False
    cfg["skills"]["enabled"] = cfg["mcp"]["enabled"] = False
    config = folder / "config.yaml"
    config.write_text(yaml.safe_dump(cfg))
    rows = []
    for peer in args.clients:
        rows.append(trial(peer, tools, folder / peer, config))
        print(peer, rows[-1]["results"], flush=True)
    save(folder / "replay.json", {"offline": True, "clients": rows})


if __name__ == "__main__":
    main()
