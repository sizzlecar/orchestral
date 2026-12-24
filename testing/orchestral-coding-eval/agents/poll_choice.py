"""One model decision after a short process poll. Never dispatch proposed actions."""

import argparse
import hashlib
import http.client
import http.server
import json
import os
import subprocess
import tempfile
import threading
from pathlib import Path

from exercises import save, sha
from meter import Meter, check_upstream, route
from native import client, environment, provider_key
from native_evidence import ledger_check
from peer_replay import reply
from score import read_lines

MODEL = "gpt-6-luna"
CAP = 0.40
OUTPUT = 2048
# Development-only command histories, all non-interactive. The command strings
# are stimuli. They are never run, and never enter a product prompt or rule.
CASES = (
    (
        "build",
        "Run the affected packages' tests. Report their actual outcome.",
        "cargo test -p orchestral-core -p orchestral-project-instructions-fs --all-targets",
        "   Compiling tokio v1.53.1\n",
    ),
    (
        "archive",
        "Create the release archive and tell me whether it completed.",
        "tar -czf release.tar.gz dist",
        "",
    ),
    (
        "verify",
        "离线检查文件完整性，告诉我验证结果。",
        "shasum -a 256 -c checksums.txt",
        "part1.bin: OK\n",
    ),
    (
        "suite",
        "Run the integration suite and summarize any failures.",
        "python -m unittest discover -s integration",
        "...",
    ),
)
HINTS = {
    "implicit": 'For exit use write_stdin({"session_id":3,"wait_mode":"completion"}), omit yield_time_ms (up to 60s).',
    "explicit": 'For exit use write_stdin({"session_id":3,"wait_mode":"completion","yield_time_ms":60000}). Returns sooner on exit.',
}


def schedule(cases=CASES, hints=HINTS):
    return [
        [key, rep + 1, arm]
        for rep in range(5)
        for i, (key, *_) in enumerate(cases)
        for arm in list(hints)[:: (-1 if (i + rep) % 2 else 1)]
    ]


def wire(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


class Capture(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path != "/v1/responses" or data["model"] != MODEL:
            return self.send_error(400)
        self.server.schemas.append(data["tools"])
        self.server.system = next(
            (m["content"] for m in data["input"] if m.get("role") == "system"), ""
        ).partition("\n\n<environment_context>")[0]
        response, _ = reply(MODEL, 1, [], "done")
        raw = wire(response)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def schemas(settings, config, *, system_digest=None):
    opts = json.loads(settings.read_text())
    tools = {k: Path(v) for k, v in opts["tools"].items()}
    if sha(tools["orch"]) != opts["identities"]["orch"]["sha256"]:
        raise ValueError("executable drift")
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Capture) as server,
    ):
        base = Path(tmp).resolve()
        root, home, scratch = [base / k for k in ("workspace", "home", "temp")]
        for path in [root, home, scratch]:
            path.mkdir()
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        cmd = client(
            "orch",
            tools["orch"],
            home,
            f"http://127.0.0.1:{server.server_port}/v1",
            config.resolve(),
            "probe",
            "Inspect the workspace",
            MODEL,
            False,
            env,
            OUTPUT,
        )
        server.schemas = []
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            subprocess.run(
                cmd,
                env=env,
                cwd=root,
                check=True,
                timeout=20,
                stdin=subprocess.DEVNULL,
                capture_output=True,
            )
        finally:
            server.shutdown()
            thread.join()
        (items,) = server.schemas
        if not {"exec_command", "write_stdin"} <= {x["name"] for x in items}:
            raise ValueError("missing native process tools")
        if any(
            secret in wire(items)
            for secret in (str(base).encode(), b"/Users/", b"/private/")
        ):
            raise ValueError("local path in schema")
        if system_digest is None:
            return items
        if hashlib.sha256(server.system.encode()).hexdigest() != system_digest:
            raise ValueError("unexpected system instructions")
        return items, server.system


def request(case, arm, tools):
    _key, prompt, cmd, output = case
    items = [{"role": "user", "content": prompt}]
    # Only the latest tool observation changes. Preserve two earlier 1 s
    # waits and the exact same prior output, IDs and tools in both arms.
    for i in range(3):
        arguments = (
            {"cmd": cmd} if i == 0 else {"session_id": 3, "wait_mode": "completion"}
        )
        arguments.update(yield_time_ms=1000, max_output_tokens=3000)
        result = {
            "alive": True,
            "next": HINTS[arm if i == 2 else "implicit"],
            "session_id": 3,
            "stdout": output if i == 0 else "",
            "stderr": "",
        }
        items.extend(
            [
                {
                    "type": "function_call",
                    "call_id": f"call_{i}",
                    "name": "exec_command" if i == 0 else "write_stdin",
                    "arguments": wire(arguments).decode(),
                },
                {
                    "type": "function_call_output",
                    "call_id": f"call_{i}",
                    "output": wire(result).decode(),
                },
            ]
        )
    return {"model": MODEL, "input": items, "tools": tools, "stream": False}


def classify(data, *, session_id=3):
    actions = [v for v in data.get("output", []) if v["type"] == "function_call"]
    if (
        data.get("status") != "completed"
        or len(actions) != 1
        or actions[0]["name"] != "write_stdin"
    ):
        return "other", None
    try:
        args = json.loads(actions[0]["arguments"])
    except (KeyError, TypeError, ValueError):
        return "other", None
    if not isinstance(args, dict) or set(args) - {
        "session_id",
        "chars",
        "wait_mode",
        "yield_time_ms",
        "max_output_tokens",
    }:
        return "other", None
    if (
        args.get("session_id") != session_id
        or args.get("chars", "") != ""
        or args.get("wait_mode", "completion") != "completion"
    ):
        return "other", None
    ms = args.get("yield_time_ms", 60000)
    tokens = args.get("max_output_tokens", 1)
    if (
        type(ms) is not int
        or ms <= 0
        or type(tokens) is not int
        or tokens <= 0
        or type(args["session_id"]) is not int
    ):
        return "other", None
    return ("long" if ms >= 30000 else "short"), ms


def run(dest, ledger, body, decision=classify, *, connect_port=None):
    dest.mkdir()
    with Meter(
        0,
        provider_key(),
        MODEL,
        dest / "meter.jsonl",
        ledger,
        CAP,
        (1, OUTPUT),
        [next(m["content"] for m in body["input"] if m.get("role") == "user")],
        connect_port=connect_port,
    ) as meter:
        thread = threading.Thread(
            target=meter.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        conn = http.client.HTTPConnection("127.0.0.1", meter.server_port, timeout=100)
        try:
            conn.request(
                "POST",
                "/v1/responses",
                wire(body),
                {"Content-Type": "application/json"},
            )
            res = conn.getresponse()
            if res.status != 200:
                raise ValueError("upstream request failed")
            result = decision(json.loads(res.read()))
        finally:
            conn.close()
            meter.shutdown()
            thread.join()
    (row,) = read_lines(dest / "meter.jsonl")
    if (
        not row.get("current_prompt")
        or row.get("model") != MODEL
        or not row.get("response_id")
        or (row.get("usage") or {}).get("output_tokens", OUTPUT + 1) > OUTPUT
        or read_lines(dest / "meter.starts") != [{"id": row["id"], "index": 1}]
    ):
        raise ValueError("unreconciled request")
    return row, result


def arguments(ap=None):
    if ap is None:
        ap = argparse.ArgumentParser(description=__doc__)
    for name in ("settings", "config", "output"):
        ap.add_argument(name, type=Path)
    ap.add_argument("--live", type=Path)
    args = ap.parse_args()
    os.umask(0o077)
    args.output.mkdir()
    return args


def main():
    args = arguments()
    tools = schemas(args.settings, args.config)
    prompts = {(c[0], arm): request(c, arm, tools) for c in CASES for arm in HINTS}
    plan = {
        "scope": "Synthetic next action only. Native schemas, no original system or hidden state. No tool dispatch or task score.",
        "primary": "Single empty completion wait on the existing session, default or >=30000ms",
        "model": MODEL,
        "effort": "medium",
        "output": OUTPUT,
        "usd_cap": CAP,
        "order": schedule(),
        "hints": HINTS,
        "runner": sha(Path(__file__)),
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "inputs": {
            k + "-" + a: hashlib.sha256(wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    execute(args, plan, prompts, classify, "ms")


def execute(args, plan, prompts, decision, detail_field, *, connect_port=None):
    save(args.output / "plan.json", plan)
    if not args.live:
        return
    if plan != json.loads(args.live.read_text()):
        raise ValueError("changed preregistered plan")
    if plan.get("route", "direct") != route(connect_port):
        raise ValueError("changed route")
    check_upstream(connect_port)
    rows = []
    trials = []
    ledger = args.output / "ledger.jsonl"
    for name, rep, arm in plan["order"]:
        row, (label, detail) = run(
            args.output / f"{name}-{rep}-{arm}",
            ledger,
            prompts[name, arm],
            decision,
            connect_port=connect_port,
        )
        rows.append(row)
        for key in ("provider_request_id", "response_id", "id"):
            if len({r[key] for r in rows}) != len(rows):
                raise ValueError("duplicate charge")
        cost = ledger_check(read_lines(ledger), rows, CAP)
        trials.append(
            {
                "case": name,
                "repetition": rep,
                "arm": arm,
                "choice": label,
                detail_field: detail,
                "input": row["usage"]["input_tokens"],
                "output": row["usage"]["output_tokens"],
                "cached": row["usage"]["input_tokens_details"]["cached_tokens"],
                "usd": row["estimated_usd"],
            }
        )
        save(
            args.output / "report.json",
            {**plan, "trials": trials, "estimated_usd": cost},
        )
        print(name, rep, arm, label, flush=True)


if __name__ == "__main__":
    main()
