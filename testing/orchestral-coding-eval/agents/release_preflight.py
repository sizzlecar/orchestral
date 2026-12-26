"""Check individual C05 rejection receipts and the exact moment a write becomes visible."""

import argparse
import http.server
import json
import subprocess
import tempfile
import threading
from pathlib import Path

from edit_capture import Capture
from exercises import sha
from native import client
from poll_choice import MODEL, OUTPUT, wire


class Observe(Capture):
    def do_POST(self):
        s = self.server
        s.states.append(
            [(s.root / "entry.txt").exists(), len(list(s.base.rglob("effect-*.json")))]
        )
        super().do_POST()


def attempt(binary, config, reverse):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Observe) as server,
    ):
        base = Path(tmp).resolve()
        home, root, scratch = [base / k for k in ("home", "workspace", "temp")]
        for path in (home, root, scratch):
            path.mkdir()
        server.root, server.base, server.states = root, base, []
        fixture = base / "fixture.yaml"
        fixture.write_bytes(config.read_bytes())
        env = {
            "HOME": str(home),
            "TMPDIR": str(scratch),
            "PATH": "/usr/bin:/bin",
            "LC_ALL": "C",
            "OPENAI_API_KEY": "offline",
        }
        cmd = client(
            "orch",
            binary,
            home,
            f"http://127.0.0.1:{server.server_port}/v1",
            fixture,
            "reject-siblings",
            "Create an entry",
            MODEL,
            False,
            env,
            OUTPUT,
        )
        server.seen = []
        args = {"path": "entry.txt", "mode": "create", "content": "once"}
        write = ("file_write", wire(args).decode())
        batch = [write, ("unavailable_tool", "{}")]
        if reverse:
            batch.reverse()
        server.script = [batch, [write]]
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            out = subprocess.run(
                cmd, cwd=root, env=env, timeout=18, capture_output=True, check=False
            )
        finally:
            server.shutdown()
            thread.join()

        if out.returncode or out.stdout.strip() != b"OK" or len(server.seen) != 3:
            raise ValueError("unexpected terminal status or model requests")
        if server.states != [[False, 0], [False, 0], [True, 1]]:
            raise ValueError(f"wrong dispatch timing {server.states}")
        rejected = rejections(server.seen[1]["input"])
        (log,) = base.rglob("effect-*.json")
        events = [e["payload"] for e in json.loads(log.read_bytes())]
        if (
            [e["type"] for e in events]
            != ["prepared", "invoked", "observed", "committed"]
            or events[0]["effect"]["invocation"]["arguments"] != args
            or events[2]["outcome"]["status"] != "completed"
            or (root / "entry.txt").read_text() != "once"
        ):
            raise ValueError("wrong corrected effect")
        return {
            "calls": [name for name, _ in batch],
            "rejected": rejected,
            "file_and_effect_count_before_requests": server.states,
        }


def rejections(items):
    results = {}
    for item in items:
        if item.get("type") != "function_call_output":
            continue
        key = item["call_id"]
        receipt = json.loads(item["output"])
        result = receipt["result"]
        if (
            key in results
            or receipt["is_error"] is not True
            or result["status"] != "rejected"
            or result["code"] != "tool_not_found"
            or "unavailable_tool" not in result["message"]
        ):
            raise ValueError("incomplete or duplicate rejection")
        results[key] = result["code"]
    if set(results) != {"call_0_0", "call_0_1"}:
        raise ValueError("wrong call IDs")
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("config", type=Path)
    args = parser.parse_args()
    rows = [
        attempt(args.binary.resolve(), args.config, reverse)
        for _ in range(5)
        for reverse in (False, True)
    ]
    print(
        json.dumps(
            {
                "binary": sha(args.binary),
                "config": sha(args.config),
                "driver": sha(Path(__file__)),
                "rows": rows,
            },
            indent=2,
        )
    )
