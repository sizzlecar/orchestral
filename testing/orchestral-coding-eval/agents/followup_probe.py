"""Reproduce a first-response length stop on a fresh native follow-up process.

Reuse only the first turn from specified public study fixtures. Never reuse a
reference answer for the second turn. Upstream access is opt-in for the single
tool-disabled correction. A visible reply still requires content review.
"""

import argparse
import io
import json
import os
import shutil
import subprocess
import tempfile
import threading
from pathlib import Path

from exercise_receipts import read
from exercises import practice, save, sha
from meter import Handler, Meter
from native import client, environment, provider_key
from native_evidence import ledger_check
from peer_replay import reply
from redraft_study import CASES
from score import read_lines
from study_receipts import design

ORDER = ("DX1-3", "D03-3", "DX2-2", "DX3-2")
MODEL = "gpt-6-luna"
CAP = 0.25


class Stop(Handler):
    def do_POST(self):
        server = self.server
        server.count += 1
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        body = json.loads(raw)
        if self.path != "/v1/responses" or body.get("model") != MODEL:
            return self.send_error(400)
        if server.count == 1:
            server.initial = body
            server.evidence_count = sum(
                r.get("type") == "function_call_output" for r in body["input"]
            )
            response, _ = reply(MODEL, 1, [], "DRAFT_ONLY_" * 66)
            response.update(
                status="incomplete", incomplete_details={"reason": "max_output_tokens"}
            )
            response["usage"]["output_tokens"] = 4096
        elif server.count == 2:
            original = server.initial
            if not (
                server.evidence_count
                and original["tools"]
                and body.get("tool_choice") == "none"
                and body.get("tools") == original["tools"]
                and body["input"][:-1] == original["input"]
                and body["input"][-1]["role"] == "system"
                and "DRAFT_ONLY_" not in json.dumps(body)
            ):
                return self.send_error(409)
            server.clean = True
            if server.live:
                self.rfile = io.BytesIO(raw)
                return super().do_POST()
            response, _ = reply(MODEL, 2, [], "FINAL_ONLY")
        else:
            return self.send_error(409)
        data = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def run(args, key, arm, tools, ledger):
    dst = args.output / (key + "-" + arm)
    dst.mkdir()
    source = args.study / (key + "-baseline")
    first = source / "turn-1"
    task = CASES[key.split("-")[0]]
    users = [practice.prompt(task, i) for i in (1, 2)]
    manifest = read(source / "meter/manifest.json")
    (archive,) = (first / "sessions").glob("*/session-*.json")
    if (
        manifest["client"] != "orch"
        or manifest["model"] != MODEL
        or read(first / "delta.json")
        or (first / "prompt.txt").read_text() != users[0]
        or (source / "turn-2/prompt.txt").read_text() != users[1]
        or {r["session_id"] for r in read(archive)} != {manifest["session"]}
    ):
        raise ValueError("unexpected public follow-up fixture")
    live = arm == "after" and args.live
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        root, home, scratch = [base / n for n in ("work", "home", "tmp")]
        home.mkdir()
        scratch.mkdir()
        practice.prepare(task, root)
        target = (
            root
            / ".orchestral/agent-journal/sessions"
            / archive.relative_to(first / "sessions")
        )
        target.parent.mkdir(parents=True)
        shutil.copyfile(archive, target)
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "fixture-only"
        with Meter(
            0,
            provider_key() if live else "",
            MODEL,
            dst / "meter.jsonl",
            ledger,
            CAP,
            (1, 4096),
            users,
        ) as server:
            server.RequestHandlerClass = Stop
            server.count = server.evidence_count = 0
            server.live = live
            server.clean = False
            thread = threading.Thread(
                target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
            )
            thread.start()
            try:
                cmd = client(
                    "orch",
                    getattr(args, arm).resolve(),
                    home,
                    f"http://127.0.0.1:{server.server_port}/v1",
                    str((args.study / "config.yaml").resolve()),
                    manifest["session"],
                    users[1],
                    MODEL,
                    True,
                    env,
                    4096,
                )
                proc = subprocess.run(
                    cmd,
                    cwd=root,
                    env=env,
                    text=True,
                    check=False,
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    timeout=150,
                )
            finally:
                server.shutdown()
                thread.join()
        (dst / "stderr.txt").write_text(proc.stderr)
        (dst / "answer.txt").write_text(proc.stdout)
        initial = len(read(archive))
        events = read(target)[initial:]
        if (
            not server.evidence_count
            or any(r["payload"]["type"] == "tool_exchange_committed" for r in events)
            or "DRAFT_ONLY_" in json.dumps(events)
        ):
            raise ValueError("prior evidence missing, tool dispatched or draft leaked")
        if arm == "before":
            if (
                server.count != 1
                or not proc.returncode
                or "OutputTokens" not in proc.stderr
            ):
                raise ValueError("prior failure not reproduced")
        elif server.count != 2 or not server.clean:
            raise ValueError("missing isolated recovery")
        elif not live and (proc.returncode or proc.stdout.strip() != "FINAL_ONLY"):
            raise ValueError("delivery failed")
        result = {
            "case": key,
            "arm": arm,
            "first_turn": sha(archive),
            "prior_results": server.evidence_count,
            "attempts": server.count,
            "exit": proc.returncode,
            "delivered": proc.returncode == 0 and bool(proc.stdout.strip()),
        }
        if live:
            (charge,) = read_lines(dst / "meter.jsonl")
            (start,) = read_lines(dst / "meter.starts")
            if (
                start != {"id": charge["id"], "index": 1}
                or charge.get("calls")
                or not charge.get("current_prompt")
                or charge.get("model") != MODEL
                or charge.get("estimated_usd") is None
                or server.success() != result["delivered"]
            ):
                raise ValueError("unreconciled redraft")
            result.update(
                estimated_usd=charge["estimated_usd"],
                input=charge["usage"]["input_tokens"],
                output=charge["usage"]["output_tokens"],
                reasoning=charge["usage"]["output_tokens_details"]["reasoning_tokens"],
            )
        return result


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for key in ("study", "settings", "before", "after", "output"):
        ap.add_argument(key, type=Path)
    ap.add_argument("--live", action="store_true")
    args = ap.parse_args()
    os.umask(0o077)
    design(args.study)
    args.output.mkdir()
    tools = {k: Path(v) for k, v in read(args.settings)["tools"].items()}
    ledger = args.output / "ledger.jsonl"
    report = {
        "scope": "Public first-turn journal with synthetic length stop. Only the recovery can call the model. No content score.",
        "model": MODEL,
        "effort": "medium",
        "live": args.live,
        "output_limit": 4096,
        "usd_cap": CAP,
        "max_requests": len(ORDER),
        "script": sha(Path(__file__)),
        "before": sha(args.before),
        "after": sha(args.after),
        "trials": [],
    }
    save(args.output / "plan.json", report)
    for key in ORDER:
        for arm in ("before", "after"):
            row = run(args, key, arm, tools, ledger)
            print(key, arm, row["prior_results"], row["delivered"], flush=True)
            report["trials"].append(row)
    if args.live:
        charges = [
            read_lines(args.output / (k + "-after") / "meter.jsonl")[0] for k in ORDER
        ]
        for field in ("provider_request_id", "response_id", "id"):
            if len({c[field] for c in charges if c.get(field)}) != len(ORDER):
                raise ValueError("missing or repeated request")
        report["estimated_usd"] = ledger_check(read_lines(ledger), charges, CAP)
    save(args.output / "report.json", report)


if __name__ == "__main__":
    main()
