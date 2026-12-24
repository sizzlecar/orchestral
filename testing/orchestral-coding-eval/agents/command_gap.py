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


def batch(index, overlap):
    if not overlap:
        return [(COMMAND.format(index), f"step-{index}")]
    return [
        (
            (
                f"echo start-{i} >> starts && sleep {delay} && "
                f"echo end-{i} >> starts && echo result-{i}"
            ),
            f"result-{i}",
        )
        for i, delay in enumerate((1, 0.5))
    ]


def overlap_observation(lines):
    if sorted(lines) != ["end-0", "end-1", "start-0", "start-1"] or any(
        lines.index(f"start-{i}") >= lines.index(f"end-{i}") for i in range(2)
    ):
        raise ValueError("invalid process markers")
    return all(line.startswith("start-") for line in lines[:2])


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
                (v["call_id"], json.dumps(v["output"]))
                for v in body["input"]
                if v.get("type") == "function_call_output"
                and v["call_id"].startswith(f"call_{idx - 1}_")
            ]
            expected = batch(idx - 1, server.overlap)
            if len(values) != len(expected) or any(
                key != f"call_{idx - 1}_{i}" or expected[i][1] not in value
                for i, (key, value) in enumerate(values)
            ):
                server.errors.append(f"unexpected tool result at {idx}")
        if idx > server.steps or body["model"] != MODEL:
            server.errors.append("unexpected model request")
            self.send_error(400)
            return
        actions = []
        for cmd, _ in batch(idx, server.overlap) if idx < server.steps else []:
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


def trial(peer, binary, tools, config, evidence, *, overlap=False):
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
        server.steps = 1 if overlap else STEPS
        server.overlap = overlap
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
        if server.errors or len(server.gaps) != server.steps:
            raise ValueError((peer, server.errors, len(server.gaps)))
        row = {"gap_ns": server.gaps}
        lines = (root / "starts").read_text().splitlines()
        if overlap:
            row.update(markers=lines, overlap=overlap_observation(lines))
        elif lines != [f"step-{i}" for i in range(STEPS)]:
            raise ValueError("invalid serial process markers")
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
            if len(wall) != (2 if overlap else STEPS):
                raise ValueError("unexpected effect count")
            row["command_total_seconds"] = sum(wall)
        return row


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--overlap", action="store_true")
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
    if args.overlap:
        report["batch"] = batch(0, True)
    for n in range(7):
        rows = {}
        for arm in list(binaries) if n % 2 else list(reversed(binaries)):
            peer = arm if arm in ("pi", "opencode") else "orch"
            rows[arm] = trial(
                peer,
                binaries[arm],
                tools,
                args.config,
                args.output.resolve().parent,
                overlap=args.overlap,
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
