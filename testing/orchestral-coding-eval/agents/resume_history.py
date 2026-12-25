"""Replay an admitted public two-turn A task against a loopback-only text reply.

Use a disposable copy of the journal prefix, without invoking any recorded tools.
"""

import argparse
import hashlib
import http.server
import json
import subprocess
import tempfile
import threading
from pathlib import Path

from action_trace import EDITS, load
from command_costs import observed_workspace
from exercises import save, sha
from native import client, environment
from peer_replay import reply
from poll_choice import MODEL, OUTPUT, wire
from score import calls_in_order


class Local(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path != "/v1/responses" or body["model"] != MODEL:
            return self.send_error(400)
        self.server.calls.append(body)
        res, events = reply(body["model"], 1, [], "Done")
        stream = body.get("stream")
        raw = (
            (
                "".join(
                    f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                )
                + "data: [DONE]\n\n"
            ).encode()
            if stream
            else wire(res)
        )
        self.send_response(200)
        self.send_header(
            "Content-Type", "text/event-stream" if stream else "application/json"
        )
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def capture(
    folder,
    settings,
    config,
    instructions,
    length,
    larger=False,
    *,
    fingerprint=False,
    narrow=False,
):
    opts = json.loads(settings.read_text())
    tools = {k: Path(v) for k, v in opts["tools"].items()}
    if sha(tools["orch"]) != opts["identities"]["orch"]["sha256"]:
        raise ValueError("executable drift")
    (journal,) = (folder / "session-journals").rglob("session-*.json")
    rows = json.loads(journal.read_bytes())
    first, second = [
        i for i, r in enumerate(rows) if r["payload"]["type"] == "run_input_committed"
    ]
    session = rows[0]["session_id"]
    prompt = (folder / "turn-2/prompt.txt").read_text()
    if first != 0 or rows[second]["payload"]["message"]["content"][0]["text"] != prompt:
        raise ValueError("wrong turn")
    with (
        tempfile.TemporaryDirectory(dir="/tmp") as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Local) as server,
    ):
        base = Path(tmp).resolve()
        width = length - len(str(base).encode()) - 1
        if not 1 <= width <= 250:
            raise ValueError("cannot match original workspace length")
        root, home, scratch = [base / k for k in ("w" * width, "home", "temp")]
        for p in (root, home, scratch):
            p.mkdir()
        (root / "AGENTS.md").write_bytes(instructions)
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        copied = (
            root
            / ".orchestral/agent-journal/sessions"
            / journal.parent.name
            / journal.name
        )
        copied.parent.mkdir(parents=True)
        copied.write_bytes(wire(rows[:second]))
        target = base / "config.yaml"
        raw = config.read_text()
        if (
            raw.count("max_context_tokens: 131072") != 1
            or "root_dir: .orchestral/agent-journal" not in raw
        ):
            raise ValueError("unexpected config")
        if narrow:
            if larger:
                raise ValueError("choose only one context control")
            raw = raw.replace("max_context_tokens: 131072", "max_context_tokens: 32768")
        if larger:
            raw = raw.replace(
                "max_context_tokens: 131072", "max_context_tokens: 262144"
            )
        target.write_text(raw)
        cmd = client(
            "orch",
            tools["orch"],
            home,
            f"http://127.0.0.1:{server.server_port}/v1",
            target,
            session,
            prompt,
            MODEL,
            True,
            env,
            OUTPUT,
        )
        server.calls = []
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            trial = subprocess.run(
                cmd, check=False, env=env, cwd=root, capture_output=True, timeout=15
            )
            if trial.returncode:
                raise ValueError("failed cli")
        finally:
            server.shutdown()
            thread.join()
        (body,) = server.calls
        seen = {m["call_id"] for m in body["input"] if m.get("type") == "function_call"}
        results = {
            m["call_id"]
            for m in body["input"]
            if m.get("type") == "function_call_output"
        }
        users = [m["content"] for m in body["input"] if m.get("role") == "user"]
        if (
            users != [rows[first]["payload"]["message"]["content"][0]["text"], prompt]
            or results != seen
            or len(seen) != sum(m.get("type") == "function_call" for m in body["input"])
            or len(results)
            != sum(m.get("type") == "function_call_output" for m in body["input"])
        ):
            raise ValueError("invalid replay")
        missing = []
        expected = set()
        for r in rows[:second]:
            if r["payload"]["type"] == "tool_exchange_committed":
                ids = {
                    m["extensions"]["openai/tool_call_id"]
                    for m in r["payload"]["assistant"]["content"]
                    if m["type"] == "tool_call"
                }
                if not ids or ids & expected or (ids & seen and not ids <= seen):
                    raise ValueError("ambiguous exchange")
                expected.update(ids)
                if not ids <= seen:
                    missing.append(r["session_seq"])
        if not seen <= expected:
            raise ValueError("unexpected invocation")
        result = {
            "bytes": len(wire(body)),
            "opaque_reasoning_bytes": sum(
                len(m.get("encrypted_content", "").encode())
                for m in body["input"]
                if m.get("type") == "reasoning"
            ),
            "visible_calls": len(seen),
            "deferred": missing,
        }
        if fingerprint:
            # Only the disposable workspace path differs between clients.
            result["request_sha256"] = hashlib.sha256(
                wire(body).replace(str(root).encode(), b"/workspace")
            ).hexdigest()
        return result


def lines(actions, skip=()):
    seen = set()
    for a in actions:
        if a.start + 1 in skip or a.tool != "file_read" or a.error is not False:
            continue
        page = a.result
        if page.get("truncated_line_numbers") != []:
            continue
        text = page["content"].splitlines(keepends=True)
        if len(text) != page["end_line"] - page["start_line"] + 1:
            raise ValueError("line count mismatch")
        if not page["eof"] and not text[-1].endswith("\n"):
            text.pop()
        for n, s in enumerate(text, page["start_line"]):
            seen.add((page["workspace"], page["path"], page["revision"], n, s))
    return seen


def analyze(folder, settings, config, instructions):
    earlier, current = [load(folder, "orch", t, expand_artifacts=False) for t in (1, 2)]
    workspace = observed_workspace(earlier)
    if not workspace:
        raise ValueError("missing workspace")
    width = len(str(workspace).encode())
    before, after = [
        calls_in_order(folder / "meter" / f"turn-{t}.jsonl") for t in (1, 2)
    ]
    original, wider = [
        capture(folder, settings, config, instructions, width, flag)
        for flag in (False, True)
    ]
    if (
        original["bytes"] != after[0]["request_bytes"]
        or wider["deferred"]
        or wider["visible_calls"] != len(earlier)
    ):
        raise ValueError("unexpected replay")
    boundary = min((a.start for a in current if a.tool in EDITS), default=float("inf"))
    reads = lines([a for a in current if a.start < boundary])
    repeated = reads & lines(earlier)
    missing = repeated - lines(earlier, original["deferred"])
    return {
        "original": original,
        "expanded": wider,
        "both_user_inputs_present": True,
        "prior_last_input": before[-1]["usage"]["input_tokens"],
        "resume_input": after[0]["usage"]["input_tokens"],
        "resume_cached": after[0]["usage"]["input_tokens_details"]["cached_tokens"],
        "unique_rereads": len(repeated),
        "only_in_deferred": len(missing),
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "settings", "output"):
        p.add_argument(name, type=Path)
    p.add_argument("--task", required=True)
    opts = p.parse_args()
    plan = json.loads(opts.registration.read_text())
    if (
        opts.output.exists()
        or opts.task not in plan["tasks"]
        or next(iter(plan["clients"])) != "orch"
        or plan["model"] != MODEL
        or sha(opts.settings) != plan["settings"]["orch"]
        or json.loads(opts.settings.read_text())["identities"]["orch"]["sha256"]
        != plan["clients"]["orch"]["sha256"]
    ):
        raise ValueError("wrong campaign or output exists")
    instructions = subprocess.check_output(["git", "show", plan["base"] + ":AGENTS.md"])
    root = opts.root / "jobs"
    config = root / "agent-config.yaml"
    save(
        opts.output,
        {
            "scope": "Local text-only replay of public A turn two. Match original path length and request byte count, not a proof of byte identity or provider cache behavior. Double context only in a local control. Count distinct identical file lines at same revision before the first dedicated edit. No task credit.",
            "task": opts.task,
            "registration": sha(opts.registration),
            "script": sha(Path(__file__)),
            "config": sha(config),
            "attempts": [
                analyze(
                    root / "client-0" / opts.task / f"attempt-{i}",
                    opts.settings,
                    config,
                    instructions,
                )
                for i in range(1, 6)
            ],
        },
    )


if __name__ == "__main__":
    main()
