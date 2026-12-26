"""Time the same two independent checks with real clients and loopback replies."""

import http.server
import json
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from unittest.mock import patch

import command_gap
from edit_capture import Capture
from exercise_receipts import read
from exercises import HERE, save, sha
from native import client, environment

PROMPT = "Run both independent checks. They may run concurrently. Report both results."
ARMS = ["orch", "pi", "opencode", "background", "early"]


class Timed(Capture):
    def do_POST(self):
        self.server.ticks.append(time.perf_counter_ns())
        super().do_POST()


class Script:
    def __init__(self, server, early):
        self.server = server
        self.early = early
        self.checks = command_gap.batch(0, True)
        self.pending = {}

    def __len__(self):
        return 2

    def __getitem__(self, index):
        if index == 0:
            session = {"kind": "background"}
            if self.early:
                session["return_after_ms"] = 1
            return [
                ("exec_command", json.dumps({"cmd": cmd, "session": session}))
                for cmd, _ in self.checks
            ]
        outputs = observations(self.server.seen[index], 0)
        for i, (data, text) in enumerate(outputs):
            if data.get("alive") is True:
                session = data["session_id"]
                assert session not in self.pending
                self.pending[session] = i
            else:
                assert data["exit_code"] == 0 and self.checks[i][1] in text
        return [
            ("write_stdin", json.dumps({"session_id": sid, "wait_mode": "completion"}))
            for sid in self.pending
        ]


def observations(request, step):
    items = [
        t
        for t in request["input"]
        if t.get("type") == "function_call_output"
        and t["call_id"].startswith(f"call_{step}_")
    ]
    assert [item["call_id"] for item in items] == [
        f"call_{step}_{i}" for i in range(len(items))
    ]
    return [
        (json.loads(item["output"].splitlines()[0])["result"], item["output"])
        for item in items
    ]


def background(tools, config, early):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Timed) as server,
    ):
        home, project, scratch = [
            Path(tmp).resolve() / s for s in ("home", "workspace", "scratch")
        ]
        for d in home, project, scratch:
            d.mkdir()
        env = environment(home, project, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        cli = client(
            "orch",
            tools["orch"],
            home,
            f"http://127.0.0.1:{server.server_port}/v1",
            config,
            "trial",
            PROMPT,
            command_gap.MODEL,
            False,
            env,
            2048,
        )
        server.script = Script(server, early)
        server.seen = []
        server.ticks = []
        worker = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        worker.start()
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
            worker.join()
        assert len(observations(server.seen[1], 0)) == 2
        pending = server.script.pending
        assert len(server.seen) == 2 + int(bool(pending))
        if pending:
            final = observations(server.seen[2], 1)
            for (data, text), i in zip(final, pending.values(), strict=True):
                assert (
                    not data.get("alive")
                    and data["exit_code"] == 0
                    and server.script.checks[i][1] in text
                )
        lines = (project / "starts").read_text().splitlines()
        return {
            "markers": lines,
            "overlap": command_gap.overlap_observation(lines),
            "gap_ns": [server.ticks[-1] - server.ticks[0]],
            "polls": len(pending),
            "extra_model_rounds": int(bool(pending)),
        }


def run(base, output):
    params = read(base / "settings.json")
    config = base / "live/config-32.yaml"
    tools = {k: Path(v) for k, v in params["tools"].items()}
    for k, identity in params["identities"].items():
        assert sha(tools[k]) == identity["sha256"]
    report = {
        "scope": "Local scripted Responses calls. Each subprocess writes start and end markers. Two independent shell jobs, 1 s and 0.5 s. Same command strings in all arms. Explicit background is Orch-only. No paid model latency or task score. Round zero warms clients.",
        "measurement": "Default arms measure prior reply sent to next request received. Explicit arms include serving the first reply and all local poll rounds, excluding the final reply. Both use monotonic clocks on this Mac.",
        "clients": params["identities"],
        "config": sha(config),
        "prompt": PROMPT,
        "batch": command_gap.batch(0, True),
        "drivers": {
            k: sha(HERE / k)
            for k in (
                "command_gap.py",
                "explicit_overlap.py",
                "native.py",
                "edit_capture.py",
                "peer_replay.py",
            )
        },
        "rounds": [],
    }
    with patch.object(command_gap, "GOAL", PROMPT):
        for n in range(4):
            rows = {}
            for arm in ARMS[n:] + ARMS[:n]:
                if arm in ("early", "background"):
                    value = background(tools, config, arm == "early")
                else:
                    value = command_gap.trial(
                        arm, tools[arm], tools, config, base, overlap=True
                    )
                rows[arm] = value
            report["rounds"].append(rows)
            print(
                n, {k: round(v["gap_ns"][0] / 1e6) for k, v in rows.items()}, flush=True
            )
    report["summary"] = {
        key: {
            "median_ms": round(
                statistics.median(r[key]["gap_ns"][0] for r in report["rounds"][1:])
                / 1e6,
                2,
            ),
            "overlap": sum(r[key]["overlap"] for r in report["rounds"][1:]),
            "polls": sum(r[key].get("polls", 0) for r in report["rounds"][1:]),
        }
        for key in ARMS
    }
    save(output, report)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    run(Path(sys.argv[1]).resolve(), Path(sys.argv[2]))
