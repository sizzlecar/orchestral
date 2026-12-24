"""Measure input usage with fixed messages. Never execute proposed tool calls."""

import argparse
import hashlib
import http.server
import json
import subprocess
import tempfile
import threading
from pathlib import Path

import poll_choice as probe
from exercises import sha
from native import client, environment, sandbox
from peer_replay import reply
from poll_choice import MODEL, OUTPUT, wire

PROMPT = "Reply only OK."


class Capture(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.seen.append(body)
        index = len(self.server.seen) - 1
        calls = []
        if index == 0 and getattr(self.server, "pwd", None) is not None:
            calls = [
                ("exec_command", json.dumps({"cmd": "pwd", "workdir": self.server.pwd}))
            ]
        response, events = reply(body["model"], index, calls, "OK")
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


def capture(settings, config, peer, *, additional=False, pwd=False):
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
            PROMPT,
            MODEL,
            False,
            env,
            OUTPUT,
        )
        if additional:
            if peer != "orch":
                raise ValueError("additional workspace capture requires Orch")
            (base / "additional").mkdir()
            cmd.extend(["--add-dir", base / "additional"])
        if pwd:
            if peer != "orch" or additional:
                raise ValueError("pwd replay requires a single Orch workspace")
            (root / "web").mkdir()
            server.pwd = str(root / "web")
        if peer != "orch":
            cmd = sandbox(
                cmd, home, root, port, tools, scratch, config.resolve().parent
            )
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
        if pwd:
            _, req = server.seen
        else:
            (req,) = server.seen
        content = wire(req).decode().replace(str(root), "/workspace")
        if additional:
            content = content.replace(str(base / "additional"), "/additional")
        return json.loads(content)


def sanitize(req, pi_path):
    system, user = req["input"]
    if (
        system.get("role") != "system"
        or user.get("role") != "user"
        or req["model"] != MODEL
        or PROMPT not in wire(user).decode()
    ):
        raise ValueError("unexpected role or model")
    text = system["content"].replace(str(pi_path), "/opt/pi")
    if any(
        k in wire([text, req["tools"]]).decode()
        for k in ("/Users/", "/private/", "/tmp/", "sk-proj-", str(Path.home()))
    ):
        raise ValueError("host data in measurement")
    return text, req["tools"]


def strip_docs(value):
    if isinstance(value, list):
        return [strip_docs(v) for v in value]
    if isinstance(value, dict):
        return {k: strip_docs(v) for k, v in value.items() if k != "description"}
    return value


def request(text, tools):
    return {
        "model": MODEL,
        "input": [
            {"role": "system", "content": text},
            {"role": "user", "content": PROMPT},
        ],
        "tools": tools,
        "tool_choice": "none",
        "stream": False,
    }


def samples(settings, config, candidate):
    options = json.loads(settings.read_text())
    pi_path = Path(options["tools"]["pi"]).resolve().parents[2]
    sources = {
        arm: sanitize(capture(settings, config, arm), pi_path) for arm in ("orch", "pi")
    }
    prompts = {
        (sys, tools): request(s[0], t[1])
        for sys, s in sources.items()
        for tools, t in sources.items()
    }
    text, tools = sources["orch"]
    core = [
        t
        for t in tools
        if t["name"] in {"file_read", "file_edit", "file_write", "exec_command"}
    ]
    if len(core) != 4:
        raise ValueError("missing basic operations")
    for label, group in (
        ("basic", core),
        ("no_docs", strip_docs(tools)),
        ("basic_no_docs", strip_docs(core)),
    ):
        prompts["orch", label] = request(text, group)
    if candidate:
        shorter, new = sanitize(capture(candidate, config, "orch"), pi_path)
        if text != shorter or tools == new or strip_docs(tools) != strip_docs(new):
            raise ValueError("only tool descriptions may differ")
        prompts["orch", "concise"] = request(text, new)
    return prompts


def score(data):
    if data["status"] != "completed" or any(
        i["type"] == "function_call" for i in data["output"]
    ):
        raise ValueError("unexpected invocation or incomplete output")
    return "measured", {}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--candidate", type=Path)
    opts = probe.arguments(ap)
    prompts = samples(opts.settings, opts.config, opts.candidate)
    order = [
        [s, t + 1, a]
        for t in range(2)
        for s, a in list(prompts)[:: 1 if t == 0 else -1]
    ]
    plan = {
        "scope": "Synthetic OK, normalized workspace and Pi installation path, tool_choice none. Measure total provider input, including cached input. Two reversed sweeps. Basic and no_docs are diagnostic only.",
        "primary": "Report within-system tool effects, within-tools system effects and any interaction. For a candidate require unchanged tool structure and at least 10% fewer first input tokens in both sweeps. Does not demonstrate task quality or cost gains.",
        "model": MODEL,
        "effort": "medium",
        "output": OUTPUT,
        "usd_cap": probe.CAP,
        "order": order,
        "clients": json.loads(opts.settings.read_text())["identities"],
        "candidate": json.loads(opts.candidate.read_text())["identities"]["orch"]
        if opts.candidate
        else None,
        "source": sha(Path(__file__)),
        "inputs": {
            s + "-" + a: {
                "sha": hashlib.sha256(wire(req)).hexdigest(),
                "system_bytes": len(req["input"][0]["content"].encode()),
                "tool_bytes": len(wire(req["tools"])),
            }
            for (s, a), req in prompts.items()
        },
    }
    probe.execute(opts, plan, prompts, score, "details")


if __name__ == "__main__":
    main()
