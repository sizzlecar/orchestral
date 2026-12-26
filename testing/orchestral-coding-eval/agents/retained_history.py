"""Observe a two-process continuation and compare the exact prior wire prefix offline."""

import http.server
import json
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from exercise_receipts import read
from exercises import save, sha
from native import client, environment
from peer_replay import reply
from poll_choice import MODEL, wire


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        i = len(self.server.calls)
        self.server.calls.append(body)
        item = []
        if i in [0, 1, 3]:
            ids = range(2 * i, 2 * i + 2) if i < 2 else [4]
            item = [("file_read", json.dumps({"path": f"file{n}.txt"})) for n in ids]
        res, events = reply(MODEL, i + 1, item, f"Done {i}")
        n = min(self.server.input_tokens, len(wire(body)) // 3)
        res["usage"].update(input_tokens=n, output_tokens=30, total_tokens=n + 30)
        raw = (
            (
                "".join(
                    f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                )
                + "data: [DONE]\n\n"
            ).encode()
            if body["stream"]
            else wire(res)
        )
        self.send_response(200)
        self.send_header(
            "Content-Type",
            "text/event-stream" if body["stream"] else "application/json",
        )
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def trial(src, program, case="plain", prior=None):
    settings = read(src / "settings.json")
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Handler) as s,
    ):
        base = Path(tmp).resolve()
        home, root, scratch = [base / x for x in ("home", "workspace", "temp")]
        for p in (home, root, scratch):
            p.mkdir()
        for n in range(5):
            (root / f"file{n}.txt").write_text(
                f"MARK_{n}\n"
                + (f"abcdefg{n} " * 10 + "\n")
                * ((104 + 17 * n if case == "uneven" else 200) if n < 4 else 1)
            )
        config = base / "config.yaml"
        data = (
            (src / "live/config-32.yaml")
            .read_text()
            .replace(
                "  history_limit: 128",
                "  history_limit: 128\n  max_context_tokens: 65536",
            )
        )
        config.write_text(data)
        s.input_tokens = 19000 if case == "outside" else 12000
        s.calls = []
        thread = threading.Thread(
            target=s.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            results = []
            for i in range(2):
                env = environment(home, root, tools, scratch, resume=bool(i))
                env["OPENAI_API_KEY"] = "offline"
                if i and case == "changed":
                    (root / "AGENTS.md").write_text("Keep generated files intact.\n")
                cmd = client(
                    "orch",
                    program if i else prior or program,
                    home,
                    f"http://127.0.0.1:{s.server_port}/v1",
                    config,
                    "trial",
                    ("Inspect the files." if not i else "Check one more file."),
                    MODEL,
                    bool(i),
                    env,
                    4096,
                )
                p = subprocess.run(
                    cmd, cwd=root, env=env, timeout=20, capture_output=True, check=False
                )
                if p.returncode:
                    raise ValueError(p.stderr[-360:])
                rows = read(
                    next(
                        (root / ".orchestral/agent-journal/sessions").rglob(
                            "session-*.json"
                        )
                    )
                )
                assert "history_digest" not in rows[-1]["payload"]
                assert rows[-1]["payload"]["type"] == "run_output_committed"
                assert p.stdout.strip() == (b"Done 2" if not i else b"Done 4")
                results.append(rows[-1]["payload"]["usage"]["input_tokens"])
        finally:
            s.shutdown()
            thread.join()
        views = []
        for body in s.calls:
            seq = body["input"]
            calls = [m["call_id"] for m in seq if m.get("type") == "function_call"]
            outputs = [
                m["call_id"] for m in seq if m.get("type") == "function_call_output"
            ]
            assert calls == outputs
            views.append(
                [
                    len(wire(body)),
                    len(calls),
                    [j for j in range(5) if f"MARK_{j}".encode() in wire(body)],
                ]
            )
        assert len(views) == 5 and views[2][2] == [0, 1, 2, 3]
        assert len([m for m in s.calls[4]["input"] if m.get("role") == "user"]) == 2
        full = s.calls[2]["input"]
        retained = [s.calls[i]["input"][: len(full)] == full for i in (3, 4)]
        return {
            "case": case,
            "observed": results,
            "calls": [v[1] for v in views],
            "visible": [v[2] for v in views],
            "complete_prefix": retained,
            "request_bytes": [v[0] for v in views],
        }


def check(src, old, new):
    runs = []
    for case in ("plain", "uneven", "outside", "changed", "upgrade", "downgrade"):
        for i in range(5 if case in {"plain", "uneven"} else 1):
            for first, last in (
                [(0, 1)]
                if case == "upgrade"
                else [(1, 0)]
                if case == "downgrade"
                else [(0, 0), (1, 1)][:: 1 if i % 2 == 0 else -1]
            ):
                row = trial(src, (old, new)[last], case, (old, new)[first])
                runs.append({"builds": [first, last], "rep": i + 1, **row})
                print(case, i + 1, first, last, row["complete_prefix"], flush=True)
    return {
        "scope": "Two separate CLI processes, real file reads, loopback-only synthetic usage and responses. Complete prefix means exact equality of the whole prior input array. No real cache or speed measurement.",
        "driver": sha(Path(__file__)),
        "settings": sha(src / "settings.json"),
        "config": sha(src / "live/config-32.yaml"),
        "binaries": [sha(old), sha(new)],
        "runs": runs,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    src, old, new, out = map(Path, sys.argv[1:])
    save(out, check(src, old, new))
