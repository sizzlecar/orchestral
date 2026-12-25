"""Fixed-history diagnostics for two captured test outputs, no generated commands."""

import argparse
import hashlib
import http.server
import json
import re
import subprocess
import tempfile
import threading
from pathlib import Path

import poll_choice as probe
from action_trace import load
from exercises import sha
from meter import route
from native import client, environment
from peer_replay import reply
from poll_choice import wire


class Capture(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        i = len(self.server.seen)
        self.server.seen.append(body)
        calls = []
        if i < 2:
            for key in ("stdout", "stderr"):
                (self.server.cwd / key).write_text(self.server.examples[i][key])
            calls = [
                ("exec_command", json.dumps({"cmd": "cat stdout; cat stderr >&2"}))
            ]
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


def capture(binary, config, tools, examples):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Capture) as server,
    ):
        base = Path(tmp).resolve()
        home, root, scratch = [base / k for k in ("home", "workspace", "temp")]
        for p in (home, root, scratch):
            p.mkdir()
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        cmd = client(
            "orch",
            binary,
            home,
            f"http://127.0.0.1:{server.server_port}/v1",
            config.resolve(),
            "probe",
            "Inspect the two reports.",
            probe.MODEL,
            False,
            env,
            probe.OUTPUT,
        )
        server.seen, server.examples, server.cwd = [], examples, root
        th = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        th.start()
        try:
            subprocess.run(
                cmd, cwd=root, env=env, capture_output=True, check=True, timeout=22
            )
        finally:
            server.shutdown()
            th.join()
        _, _, req = server.seen
        req = json.loads(wire(req).decode().replace(str(root), "/workspace"))
        assert not any(
            t in wire(req).decode()
            for t in ("/Users/", "/private/", "/tmp/", "sk-proj-")
        )
        req["stream"] = False
        req["tool_choice"] = "none"
        return req


def main():
    if not __debug__:
        raise ValueError(
            "This diagnostic requires input validation with assertions enabled."
        )
    parser = argparse.ArgumentParser(description=__doc__)
    for p in ["settings", "jobs", "candidate", "output"]:
        parser.add_argument(p, type=Path)
    parser.add_argument("--live", type=Path)
    args = parser.parse_args()
    cfg = json.loads(args.settings.read_text())
    tools = {k: Path(v) for k, v in cfg["tools"].items()}
    assert sha(tools["orch"]) == cfg["identities"]["orch"]["sha256"]
    src = args.jobs / "client-2/instructions-path-validation/attempt-1"
    examples = [
        a.result.copy()
        for a in load(src, "orch", 1, expand_artifacts=False)
        if a.tool == "exec_command"
        and a.args == {"cmd": "cargo test -p orchestral-core"}
    ]
    assert len(examples) == 2
    for ex in examples:
        assert set(ex) == {"stderr", "stdout", "exit_code"} and ex["exit_code"] == 0
        ex["stderr"] = re.sub(
            r"/private/tmp/[^ )]+/workspace/", "/workspace/", ex["stderr"]
        )

    def rows(ex):
        return re.findall(r"^test (.+) \.\.\. ok$", ex["stdout"], re.MULTILINE)

    names = rows(examples[1])
    assert (
        len(names) == 86
        and sorted(names) == sorted(rows(examples[0]))
        and names[0] != rows(examples[0])[0]
    )
    reqs = {
        k: capture(binary, args.jobs / "agent-config.yaml", tools, examples)
        for k, binary in [("full", tools["orch"]), ("repeat", args.candidate.resolve())]
    }
    x, y = reqs.values()
    assert (
        x["input"][-1]["type"] == "function_call_output"
        and "stdout_parts" in y["input"][-1]["output"]
    )
    assert {**x, "input": []} == {**y, "input": []}
    n = 0
    for raw, rep in zip(x["input"], y["input"], strict=True):
        if raw.get("type") == "function_call_output":
            assert {**raw, "output": None} == {**rep, "output": None}
            assert "stdout_parts" in rep["output"]
            n += 1
        else:
            assert raw == rep
    assert n == 2
    assert x["input"][1]["role"] == "user"
    questions = {
        "summary": "Read the two reports already returned. For the second run only, reply with a JSON array [number of unit tests passed, unit test duration in seconds, number of doc tests passed]. Use numbers only. No markdown.",
        "order": "Read the two reports already returned. In the second report only, what are the first and last unit test names in output order? Reply with a JSON array of two complete names, without the test prefix or status. No markdown.",
    }
    counts = re.findall(
        r"test result: ok\. (\d+) passed;.*?finished in ([\d.]+)s",
        examples[1]["stdout"],
    )
    expected = {
        "summary": [int(counts[0][0]), float(counts[0][1]), int(counts[1][0])],
        "order": [names[0], names[-1]],
    }
    prompts = {
        (k, arm): {
            **r,
            "input": [r["input"][0], {"role": "user", "content": q}, *r["input"][2:]],
        }
        for k, q in questions.items()
        for arm, r in reqs.items()
    }
    order = [
        [k, i + 1, arm]
        for i in range(3)
        for j, k in enumerate(questions)
        for arm in list(reqs)[:: (-1 if (i + j) % 2 else 1)]
    ]
    plan = {
        "scope": "One recorded recheck, fixed history with normalized paths and scripted file display. Each question three pairs. Require exact responses on all six candidate calls and reduced input per pair. No task, speed or cost acceptance.",
        "order": order,
        "model": probe.MODEL,
        "effort": "medium",
        "cap": probe.CAP,
        "output_limit": probe.OUTPUT,
        "route": route(cfg["connect_port"]),
        "examples": hashlib.sha256(wire(examples)).hexdigest(),
        "driver": sha(Path(__file__)),
        "clients": {"full": sha(tools["orch"]), "repeat": sha(args.candidate)},
        "inputs": {
            k + "-" + a: hashlib.sha256(wire(r)).hexdigest()
            for (k, a), r in prompts.items()
        },
        "expected": expected,
        "questions": questions,
    }
    # Before any optional paid call, bind the normalized public observations
    # to the reviewed transcript. Never forward arbitrary local logs.
    if (
        plan["examples"]
        != "76cb517e9542eebe558bc4411dc3e1bb63ecfd7bc631f2b356121f2635cbef34"
    ):
        raise ValueError("Unexpected source reports")
    args.output.mkdir()

    def decision(data):
        k = order[decision.i][0]
        decision.i += 1
        val = "".join(
            p["text"]
            for m in data["output"]
            if m["type"] == "message"
            for p in m["content"]
            if p["type"] == "output_text"
        )
        try:
            answer = json.loads(val)
        except ValueError:
            answer = None
        return (
            "correct"
            if data["status"] == "completed" and answer == expected[k]
            else "incorrect"
        ), val[:400]

    decision.i = 0
    probe.execute(
        args, plan, prompts, decision, "response", connect_port=cfg["connect_port"]
    )


if __name__ == "__main__":
    main()
