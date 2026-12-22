"""Smoke-test the private SSH meter with a synthetic Harbor task, offline by default."""

import argparse
import hashlib
import http.client
import http.server
import json
import os
import sys
import threading
import uuid
from contextlib import contextmanager, nullcontext
from pathlib import Path
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "orchestral-coding-eval" / "agents"))
from meter import Meter
from native import CLIENTS, provider_key
from peer_replay import reply

from terminal_transport import remote_trial, run_harbor

MODEL = "gpt-6-luna"
PROMPT = "Run a shell command to copy probe.txt to copy.txt and print its contents. Report the marker as FINISHED- followed by the exact marker."
TIMEOUT_SECONDS = 12


class Synthetic(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        state = self.server
        state.calls += 1
        name = "exec_command" if state.arm == "orch" else "bash"
        cmd = "cp probe.txt copy.txt && cat copy.txt"
        if state.stall:
            cmd += " && sleep 60 && touch late"
        args = (
            {
                "cmd": cmd,
                "sandbox_permissions": "require_escalated",
                "justification": "Copy and read the disposable marker in this isolated container",
            }
            if name == "exec_command"
            else {"command": cmd, "description": "Copy and read"}
        )
        if state.stall and name == "exec_command":
            args["yield_time_ms"] = 60000
        outputs = [
            x.get("output")
            for x in data["input"]
            if x.get("type") == "function_call_output"
        ]
        if (
            self.path != "/v1/responses"
            or data["model"] != MODEL
            or data["reasoning"] != {"effort": "medium"}
            or data["max_output_tokens"] != 4096
            or data["store"] is not False
            or name not in {t["name"] for t in data["tools"]}
            or PROMPT not in json.dumps(data["input"])
            or state.calls > 2
            or (state.calls == 2 and state.marker not in json.dumps(outputs))
        ):
            return self.send_error(400)
        calls = [(name, json.dumps(args))] if state.calls == 1 else []
        response, events = reply(MODEL, state.calls, calls, "FINISHED-" + state.marker)
        response["id"] = "resp_" + uuid.uuid4().hex
        response["usage"]["input_tokens_details"] = {"cached_tokens": 0}
        if data.get("stream"):
            raw = (
                "".join(
                    f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                )
                + "data: [DONE]\n\n"
            ).encode()
            content = "text/event-stream"
        else:
            raw, content = json.dumps(response).encode(), "application/json"
        self.send_response(200)
        self.send_header("Content-Type", content)
        self.send_header("x-request-id", uuid.uuid4().hex)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


@contextmanager
def serving(server):
    with server:
        thread = threading.Thread(
            target=server.serve_forever, args=(0.05,), daemon=True
        )
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def simulated(arm, marker, *, stall=False):
    with serving(http.server.HTTPServer(("127.0.0.1", 0), Synthetic)) as server:
        server.calls, server.arm, server.marker = 0, arm, marker
        server.stall = stall

        def local(host, timeout):
            return http.client.HTTPConnection(
                "127.0.0.1", server.server_port, timeout=timeout
            )

        with patch.object(http.client, "HTTPSConnection", local):
            yield


def ssh(host, remote, port, arm, marker, job, policy):
    return remote_trial(
        host, remote, port, job, "terminal_probe", [arm, marker, policy], 235
    )


def worker(job, endpoint, arm, marker, policy, fault=None):
    sys.path.insert(0, str(HERE / "src"))
    from metered_agent import PYTHON, docker
    from phase_network import PACKAGES

    if fault not in (None, "timeout", "request-cap") or (
        fault and policy != "no-network"
    ):
        raise ValueError("unexpected failure control")

    phase = ""
    if policy == "packages":
        phase = 'network_mode = "allowlist"\nallowed_hosts = ' + json.dumps(PACKAGES)
    elif policy == "no-network":
        phase = 'network_mode = "no-network"'
    elif policy != "isolated":
        raise ValueError("unexpected network mode")
    root = Path.cwd()
    output = root / job
    os.umask(0o077)
    output.mkdir()
    task = output / "fixture"
    env, tests = task / "environment", task / "tests"
    env.mkdir(parents=True)
    tests.mkdir()
    tag = f"orcheval-local/{job}:probe"
    (task / "instruction.md").write_text(PROMPT)
    (task / "task.toml").write_text(f'''version = "1.0"
[agent]
{phase}
timeout_sec = {TIMEOUT_SECONDS if fault == "timeout" else 90}.0
[verifier]
timeout_sec = 30.0
[environment]
docker_image = "{tag}"
cpus = 1
memory = "2G"
storage = "10G"
''')
    (env / "probe.txt").write_text(marker)
    (env / "Dockerfile").write_text(f"FROM {PYTHON}\nWORKDIR /work\nCOPY probe.txt .\n")
    (tests / "test.sh").write_text(
        "#!/bin/bash\nif [ -f copy.txt ] && [ ! -L copy.txt ] && [ ! -e late ] && "
        f'[ "$(cat copy.txt)" = "{marker}" ]; then reward=1; else reward=0; fi\n'
        'echo "$reward" > /logs/verifier/reward.txt\n'
    )
    docker("build", "-q", "--network=none", "-t", tag, str(env))
    try:
        code, result, data = run_harbor(
            task, output, root / "peers", arm, endpoint, MODEL
        )
        stdout = result.parent / "agent/stdout.txt"
        print(
            json.dumps(
                {
                    "job": job,
                    "fault": fault,
                    "exit": code,
                    "client": arm,
                    "exception": (data.get("exception_info") or {}).get(
                        "exception_type"
                    ),
                    "marker": stdout.exists()
                    and "FINISHED-" + marker in stdout.read_text(),
                    "reward": (data.get("verifier_result") or {}).get("rewards"),
                    "metadata": (data.get("agent_result") or {}).get("metadata"),
                    "receipt": hashlib.sha256(result.read_bytes()).hexdigest(),
                }
            )
        )
    finally:
        docker("image", "rm", tag)


def summarize(output):
    """Export reconciled aggregate data. Never export the underlying model payloads."""
    from meter import quote

    seen, trials, mode = set(), [], set()
    charges = {
        r["id"]: r
        for r in map(json.loads, (output / "ledger.jsonl").read_text().splitlines())
    }
    for arm in CLIENTS:
        entry = json.loads((output / f"{arm}.json").read_text())
        mode.add(entry["live"])
        evidence = output / f"{arm}.jsonl"
        starts = list(
            map(json.loads, evidence.with_suffix(".starts").read_text().splitlines())
        )
        rows = list(map(json.loads, evidence.read_text().splitlines()))
        if not (
            entry["client"] == entry["metadata"]["client"] == arm
            and entry["success"]
            and entry["metadata"].get("exit_code", 0) == 0
            and not entry["exception"]
            and not entry["exit"]
            and entry["marker"]
            and entry["reward"] == {"reward": 1.0}
            and entry["metadata"]["instruction_sha256"]
            == hashlib.sha256(PROMPT.encode()).hexdigest()
            and 2 <= len(rows) == entry["requests"] <= 6
            and rows[-1].get("delivered")
            and [(r["id"], r["index"]) for r in rows]
            == [(r["id"], i) for i, r in enumerate(starts, 1) if r["index"] == i]
            and len(starts) == len(rows)
        ):
            raise ValueError(f"invalid trial for {arm}")
        for row in rows:
            keys = {
                ("local", row["id"]),
                ("response", row["response_id"]),
                ("provider", row["provider_request_id"]),
            }
            amount = quote(MODEL, row["usage"])
            if (
                any(not value for _, value in keys)
                or seen.intersection(keys)
                or row["model"] != MODEL
                or row.get("rejected")
                or row.get("disconnected")
                or not row["current_prompt"]
                or amount is None
                or amount != row["estimated_usd"]
                or charges.pop(row["id"])
                != {"id": row["id"], "phase": "settle", "usd": amount}
            ):
                raise ValueError("missing or inconsistent metering")
            seen.update(keys)
        trials.append(
            {
                "arm": arm,
                "receipt_sha256": entry["receipt"],
                "environment": entry["metadata"],
                "marker": True,
                "reward": 1.0,
                "usage": [
                    {
                        "index": r["index"],
                        "tools": r["calls"],
                        "input": r["usage"]["input_tokens"],
                        "output": r["usage"]["output_tokens"],
                        "cached": r["usage"]["input_tokens_details"]["cached_tokens"],
                        "usd": r["estimated_usd"] if entry["live"] else None,
                    }
                    for r in rows
                ],
            }
        )
    if len(mode) != 1 or charges:
        raise ValueError("mixed mode or unmatched reservations")
    return {
        "scope": "Synthetic Harbor copy and report task, independent disposable images, no benchmark score",
        "live": mode.pop(),
        "model": MODEL,
        "reasoning": "medium",
        "trials": trials,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host")
    parser.add_argument("remote")
    parser.add_argument("output", type=Path)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--packages", action="store_const", dest="policy", const="packages"
    )
    modes.add_argument(
        "--no-network", action="store_const", dest="policy", const="no-network"
    )
    parser.set_defaults(policy="isolated")
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--client", choices=CLIENTS)
    options = parser.parse_args()
    output = options.output.resolve()
    os.umask(0o077)
    output.mkdir()
    seen = set()
    for arm in [options.client] if options.client else CLIENTS:
        marker, job = uuid.uuid4().hex, "probe-" + uuid.uuid4().hex[:12]
        evidence = output / f"{arm}.jsonl"
        key = provider_key() if options.live else "synthetic"
        upstream = nullcontext() if options.live else simulated(arm, marker)
        with (
            upstream,
            serving(
                Meter(
                    0,
                    key,
                    MODEL,
                    evidence,
                    output / "ledger.jsonl",
                    0.35,
                    (6, 4096),
                    [PROMPT],
                )
            ) as meter,
        ):
            row = ssh(
                options.host,
                options.remote,
                meter.server_port,
                arm,
                marker,
                job,
                options.policy,
            )
        issued = (
            [
                json.loads(line)
                for line in evidence.with_suffix(".starts").read_text().splitlines()
            ]
            if evidence.with_suffix(".starts").exists()
            else []
        )
        ids = [r.get("provider_request_id") for r in meter.rows]
        ok = (
            len(set(ids)) == len(ids)
            and not seen.intersection(ids)
            and [(r["index"], r["id"]) for r in meter.rows]
            == [(r["index"], r["id"]) for r in issued]
            and (row.get("metadata") or {}).get("network_mode")
            == {
                "packages": "allowlist",
                "isolated": "disconnected",
                "no-network": "no-network",
            }[options.policy]
            and (row.get("metadata") or {}).get("instruction_sha256")
            == hashlib.sha256(PROMPT.encode()).hexdigest()
            and row["metadata"]["exit_code"] == 0
            and not row["exit"]
            and not row["exception"]
            and row["marker"]
            and row["reward"] == {"reward": 1.0}
            and meter.success()
            and (options.live or len(meter.rows) == 2)
            and all(
                r.get("provider_request_id") and r.get("estimated_usd") is not None
                for r in meter.rows
            )
        )
        seen.update(ids)
        row.update(success=ok, live=options.live, requests=len(meter.rows))
        (output / f"{arm}.json").write_text(json.dumps(row, indent=2))
        print(json.dumps(row), flush=True)
        if not ok:
            return 1
    return 0


if __name__ == "__main__":
    if sys.argv[1:2] == ["summarize"]:
        print(json.dumps(summarize(Path(sys.argv[2])), indent=2))
    elif sys.argv[1:2] == ["worker"]:
        worker(*sys.argv[2:])
    else:
        sys.exit(main())
