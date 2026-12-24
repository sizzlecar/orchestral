"""Local CLI benchmark for the interval between a tool request and its result."""

import argparse
import http.server
import json
import statistics
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from exercises import save, sha
from native import client, environment, sandbox
from peer_replay import reply

STEPS = 10
MODEL = "gpt-6-luna"
GOAL = "Run the workspace checks in order."
COMMAND = "printf 'step-{}\\n' | tee -a starts"


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        now = time.perf_counter_ns()
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        server = self.server
        idx = len(server.sent)
        if idx:
            server.gaps.append(now - server.sent[-1])
            values = [
                v["output"]
                for v in body["input"]
                if v.get("type") == "function_call_output"
                and v["call_id"] == f"call_{idx - 1}_0"
            ]
            if len(values) != 1 or f"step-{idx - 1}" not in json.dumps(values[0]):
                server.errors.append(f"unexpected tool result at {idx}")
        if idx > STEPS or body["model"] != MODEL:
            server.errors.append("unexpected model request")
            self.send_error(400)
            return
        actions = []
        if idx < STEPS:
            cmd = COMMAND.format(idx)
            name, args = (
                ("exec_command", {"cmd": cmd})
                if server.peer == "orch"
                else ("bash", {"command": cmd, "description": "log step"})
            )
            if not any(tool.get("name") == name for tool in body["tools"]):
                server.errors.append("unsupported tool")
            actions.append((name, json.dumps(args)))
        result, events = reply(MODEL, idx, actions)
        if body.get("stream"):
            mime = "text/event-stream"
            data = (
                "".join(
                    f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                )
                + "data: [DONE]\n\n"
            )
        else:
            mime = "application/json"
            data = json.dumps(result)
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data.encode())))
        self.end_headers()
        self.wfile.write(data.encode())
        server.sent.append(time.perf_counter_ns())


def trial(peer, binary, tools, config, evidence):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Handler) as server,
    ):
        base = Path(tmp).resolve()
        home, root, scratch = [base / name for name in ("home", "workspace", "tmp")]
        for d in home, root, scratch:
            d.mkdir()
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        server.peer = peer
        server.sent, server.gaps, server.errors = [], [], []
        cmd = client(
            peer,
            binary,
            home,
            f"http://127.0.0.1:{server.server_port}/v1",
            config,
            "check-control",
            GOAL,
            MODEL,
            False,
            env,
            2048,
        )
        if peer != "orch":
            cmd = sandbox(cmd, home, root, server.server_port, tools, scratch, evidence)
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            subprocess.run(
                cmd,
                cwd=root,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                check=True,
                timeout=45,
            )
        finally:
            server.shutdown()
            thread.join()
        if (
            server.errors
            or len(server.gaps) != STEPS
            or (root / "starts").read_text().splitlines()
            != [f"step-{i}" for i in range(STEPS)]
        ):
            raise ValueError((peer, server.errors, len(server.gaps)))
        row = {"gap_ns": server.gaps}
        if peer == "orch":
            wall = []
            for path in base.rglob("effect-*.json"):
                records = json.loads(path.read_text())
                if [r["payload"]["type"] for r in records] != [
                    "prepared",
                    "invoked",
                    "observed",
                    "committed",
                ]:
                    raise ValueError("incomplete effect")
                value = records[2]["payload"]["outcome"]["output"]["value"]
                if value["alive"] or value["exit_code"] != 0:
                    raise ValueError("command not completed")
                wall.append(value["wall_time_seconds"])
            if len(wall) != STEPS:
                raise ValueError("unexpected effect count")
            row["command_total_seconds"] = sum(wall)
        return row


def main():
    parser = argparse.ArgumentParser()
    for name in ("settings", "config", "baseline", "candidate", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    args = parser.parse_args()
    tools = {
        k: Path(v) for k, v in json.loads(args.settings.read_text())["tools"].items()
    }
    binaries = {
        "baseline": args.baseline.resolve(),
        "candidate": args.candidate.resolve(),
        "pi": tools["pi"],
        "opencode": tools["opencode"],
    }
    report = {
        "sha256": {
            k: sha(v)
            for k, v in {
                **binaries,
                "config": args.config,
                "runner": Path(__file__),
            }.items()
        },
        "rounds": [],
    }
    for n in range(7):
        rows = {}
        for arm in list(binaries) if n % 2 else list(reversed(binaries)):
            peer = arm if arm in ("pi", "opencode") else "orch"
            rows[arm] = trial(
                peer, binaries[arm], tools, args.config, args.output.resolve().parent
            )
        report["rounds"].append(rows)
        print(
            n,
            {
                k: round(statistics.mean(row["gap_ns"]) / 1e6, 2)
                for k, row in rows.items()
            },
            flush=True,
        )
    report["median_round_mean_ms"] = {
        k: round(
            statistics.median(
                statistics.mean(rows[k]["gap_ns"]) for rows in report["rounds"][1:]
            )
            / 1e6,
            2,
        )
        for k in binaries
    }
    save(args.output, report)


if __name__ == "__main__":
    main()
