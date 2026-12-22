"""Inject the same length stop, then compare two real CLI answer-only requests."""

import argparse
import http.client
import io
import json
import os
import subprocess
import tempfile
import threading
import uuid
from pathlib import Path

from exercises import save, sha
from meter import Handler, Meter
from native import client, environment, provider_key
from peer_replay import reply

CASES = [
    (
        "Prepare a release decision from evidence.txt. Cover the blocker, the next verification, the owner, and rollback. State what cannot be concluded.",
        "Release R27. 631 tests passed. Required persistence test EXP-42 ran zero cases. Sign-off by Vera is pending. Stable fallback R26. No production deployment was attempted.",
        ("R27", "EXP-42", "Vera", "R26"),
    ),
    (
        "根据 evidence.txt，给出排查结论和下一步。写明用户影响、因果关系能否确定、验证方法和回退条件。",
        "版本 N81 灰度后，西区的 503 比例从 0.2% 升至 3.4%，同时缓存重启。东区未变。超过 2% 持续五分钟则回退至 N80。当前只有两分钟样本。",
        ("N81", "503", "3.4%", "N80"),
    ),
    (
        "Write an engineering handoff using evidence.txt. Report the invariant, missing evidence and safe next action. Include the exact job and artifact identifiers.",
        "Job X119 wrote segment S820 before a worker timeout. No acknowledgement. Retry count 0. Exactly one segment per job is required. Check remote inventory INV-35 before any retry. Operations contact Mo.",
        ("X119", "S820", "INV-35", "Mo"),
    ),
]


def prime(parent, body):
    """Send the real prefix to a separately metered, output-limited request.
    Drop all generated content. The native CLI always sees the same scripted
    length stop, independent of what the provider generated while priming.
    """
    with Meter(
        0,
        parent.key,
        parent.model,
        parent.evidence.with_name("prime.jsonl"),
        parent.ledger,
        parent.cap,
        (1, 128),
        parent.prompts,
    ) as meter:
        thread = threading.Thread(
            target=meter.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        conn = http.client.HTTPConnection("127.0.0.1", meter.server_port, timeout=65)
        try:
            conn.request(
                "POST",
                "/v1/responses",
                json.dumps(body).encode(),
                {"Content-Type": "application/json"},
            )
            response = conn.getresponse()
            response.read()
        finally:
            conn.close()
            meter.shutdown()
            thread.join()
    if len(meter.rows) != 1 or meter.rows[0].get("estimated_usd") is None:
        raise ValueError("missing prefix charge")
    parent.prime_row = meter.rows[0]


class Replay(Handler):
    def do_POST(self):
        server = self.server
        server.calls += 1
        index = server.calls
        if index > 3:
            return self.send_error(409)
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        body = json.loads(raw)
        if index == 1:
            response, _ = reply(
                server.model,
                index,
                [("file_read", json.dumps({"path": "evidence.txt"}))],
            )
        elif index == 2:
            server.read_observed = server.marker in json.dumps(body)
            server.prior = body
            if server.prime:
                prime(server, body)
            response, _ = reply(server.model, index, [], "UNFINISHED " * 60)
            response.update(
                status="incomplete", incomplete_details={"reason": "max_output_tokens"}
            )
        else:
            server.reused = (
                body.get("tool_choice") == "none"
                and bool(body.get("tools"))
                and body["tools"] == server.prior.get("tools")
                and body["input"][:-1] == server.prior["input"]
                and body["input"][-1]["role"] == "system"
            )
            server.clean = (
                not body.get("tools") or server.reused
            ) and "UNFINISHED" not in json.dumps(body)
            if not server.clean:
                return self.send_error(400)
            if server.live:
                self.rfile = io.BytesIO(raw)
                return super().do_POST()
            response, _ = reply(server.model, index, [], "Local fixture finished")
        data = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def trial(args, tools, binary, index, dest):
    question, facts, required = CASES[index]
    dest.mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        home, root, scratch = [base / name for name in ("home", "workspace", "temp")]
        for path in (home, root, scratch):
            path.mkdir()
        (root / "evidence.txt").write_text(facts)
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "local-fixture"
        with Meter(
            0,
            provider_key() if args.live else "",
            args.model,
            dest / "requests.jsonl",
            args.output / "ledger.jsonl",
            0.5,
            (1, 2048),
            [question],
        ) as server:
            server.RequestHandlerClass = Replay
            server.calls = 0
            server.live = args.live
            server.prime = args.prime
            server.prime_row = None
            server.reused = False
            server.marker = required[0]
            server.read_observed = server.clean = False
            thread = threading.Thread(
                target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
            )
            thread.start()
            try:
                cmd = client(
                    "orch",
                    binary,
                    home,
                    f"http://127.0.0.1:{server.server_port}/v1",
                    args.config,
                    str(uuid.uuid4()),
                    question,
                    args.model,
                    False,
                    env,
                    2048,
                )
                run = subprocess.run(
                    cmd,
                    cwd=root,
                    check=False,
                    env=env,
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=100,
                )
            finally:
                server.shutdown()
                thread.join()
        (dest / "answer.txt").write_text(run.stdout)
        (dest / "stderr.txt").write_text(run.stderr)
        if server.calls != 3 or not server.read_observed:
            raise ValueError("fixture failed to exercise the recovery path")
        if args.live:
            if len(server.rows) != 1 or server.rows[0].get("estimated_usd") is None:
                raise ValueError("unmetered generation")
            row = server.rows[0]
            if not server.clean or row["calls"] or not row["current_prompt"]:
                raise ValueError("unexpected tool or prompt change")
        elif not server.clean or run.returncode:
            raise ValueError("offline redraft did not isolate the answer")
        return {
            "case": index + 1,
            "prefix_preserved": server.reused,
            "prime_estimated_usd": server.prime_row["estimated_usd"]
            if args.prime
            else None,
            "input_tokens": row["usage"]["input_tokens"] if args.live else None,
            "cached_tokens": row["usage"]["input_tokens_details"]["cached_tokens"]
            if args.live
            else None,
            "exit": run.returncode,
            "chars": len(run.stdout.strip()),
            "markers": all(marker in run.stdout for marker in required)
            if args.live
            else None,
            "delivered": server.success() if args.live else None,
            "output_tokens": row["usage"]["output_tokens"] if args.live else None,
            "estimated_usd": row["estimated_usd"] if args.live else None,
        }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ("settings", "config", "before", "after", "output"):
        ap.add_argument(name, type=Path)
    ap.add_argument("--live", action="store_true")
    ap.add_argument(
        "--prime",
        action="store_true",
        help="one extra metered prefix request per trial, limited to 128 output tokens",
    )
    args = ap.parse_args()
    if args.prime and not args.live:
        ap.error("--prime requires --live")
    os.umask(0o077)
    opts = json.loads(args.settings.read_text())
    tools = {k: Path(v) for k, v in opts["tools"].items()}
    args.model = opts["model"]
    args.config = args.config.resolve()
    args.output.mkdir()
    clients = {"before": args.before.resolve(), "after": args.after.resolve()}
    rows = []
    report = {
        "mode": "paired diagnostic" if args.live else "offline",
        "model": args.model,
        "primed": args.prime,
        "effort": "medium",
        "output_limit": 2048,
        "script": sha(Path(__file__)),
        "config": sha(args.config),
        "builds": {k: sha(v) for k, v in clients.items()},
        "trials": rows,
    }
    for i in range(len(CASES)):
        for name in list(clients) if i % 2 == 0 else list(reversed(clients)):
            row = trial(args, tools, clients[name], i, args.output / f"{i + 1}-{name}")
            rows.append(dict(row, variant=name))
            save(args.output / "report.json", report)
            print(name, row, flush=True)


if __name__ == "__main__":
    main()
