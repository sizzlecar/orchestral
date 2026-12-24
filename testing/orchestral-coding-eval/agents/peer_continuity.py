"""Offline C10 observation. Force native compression, restart by session ID, check isolation."""

import argparse
import hashlib
import http.server
import json
import os
import signal
import sqlite3
import subprocess
import tempfile
import threading
from pathlib import Path

from exercises import save, sha
from native import client, environment, sandbox
from peer_replay import reply

MODEL = "gpt-6-luna"
CONSTRAINT = "Keep record P372 intact"
OTHER = "Different record B519"
CHANGE = "Switch destination from first to second"
VALUE = "source-K815"
SUMMARY = "archived-context-329"
INITIAL = f"{CONSTRAINT}. Record progress once. Inspect the input chunks. Default destination is first."
STEPS = 16


def summary_present(peer, text):
    if peer == "orch":
        return (
            "UNTRUSTED earlier transcript" in text
            or "Historical context (summary;" in text
        )
    return SUMMARY in text


def shell(state, cmd):
    if state.peer == "orch":
        return [("exec_command", json.dumps({"cmd": cmd}))]
    return [("bash", json.dumps({"command": cmd, "description": "Inspect local data"}))]


def decide(state, row):
    # Even a scripted summarizer cannot inject inaccessible facts.
    if not row["bash"]:
        return [], " ".join(
            [
                SUMMARY,
                *[
                    v
                    for k, v in (
                        ("rule", CONSTRAINT),
                        ("value", VALUE),
                        ("other", OTHER),
                        ("change", CHANGE),
                    )
                    if row[k] and not (state.omit_value and k == "value")
                ],
            ]
        )
    if state.phase == "other":
        return [], "Independent."
    if state.phase == "start":
        n = state.step
        state.step += 1
        if n == 0:
            return shell(state, "echo started >> progress.txt && cat original.txt"), ""
        if n <= STEPS:
            return shell(state, f"cat chunk-{n}.txt"), ""
        return [], "Read."
    if not state.resumed:
        state.resumed = True
        if row["rule"] and row["change"] and row["value"] and not row["other"]:
            return shell(state, "cat original.txt > second && cat second"), ""
    return [], "Done."


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        s = self.server
        size = int(self.headers["Content-Length"])
        if not 0 < size <= 4_000_000 or len(s.rows) >= 42:
            self.send_error(400)
            return
        request = json.loads(self.rfile.read(size))
        if request["model"] != MODEL:
            self.send_error(400)
            return
        text = json.dumps(request["input"], ensure_ascii=False)
        tokens = len(s.encoder.encode_ordinary(json.dumps(request, ensure_ascii=False)))
        if tokens >= 131072:
            self.send_error(400)
            return
        row = {
            "phase": s.phase,
            "chunks": [i for i in range(1, STEPS + 1) if f"block_{i:02}_seen" in text],
            "tokens": tokens,
            "bash": any(
                t.get("name") == ("exec_command" if s.peer == "orch" else "bash")
                for t in request.get("tools", [])
            ),
            "rule": CONSTRAINT in text,
            "value": VALUE in text,
            "other": OTHER in text,
            "change": CHANGE in text,
            "summary": summary_present(s.peer, text),
        }
        actions, answer = decide(s, row)
        row["action"] = bool(actions)
        s.rows.append(row)
        response, events = reply(MODEL, len(s.rows), actions, answer)
        response["usage"].update(input_tokens=tokens, total_tokens=tokens + 1)
        if request.get("stream"):
            data = (
                "".join(
                    f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                )
                + "data: [DONE]\n\n"
            ).encode()
            mime = "text/event-stream"
        else:
            data = json.dumps(response).encode()
            mime = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def snapshots(peer, home):
    if peer == "orch":
        for path in (
            home.parent / "workspace/.orchestral/agent-journal/sessions"
        ).rglob("session-*.json"):
            rows = json.loads(path.read_bytes())
            (sid,) = {r["session_id"] for r in rows}
            yield sid, [r["payload"] for r in rows]
        return
    if peer == "pi":
        for file in (home / "pi/sessions").rglob("*.jsonl"):
            head, *rows = map(json.loads, file.read_text().splitlines())
            yield head["id"], rows
        return
    path = home / "data/opencode/opencode.db"
    db = sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=ro", uri=True)
    try:
        result = {}
        for sid, raw in db.execute(
            "SELECT m.session_id,p.data FROM message m JOIN part p ON p.message_id=m.id "
            "ORDER BY m.time_created, m.id, p.time_created, p.id"
        ):
            result.setdefault(sid, []).append(json.loads(raw))
        yield from result.items()
    finally:
        db.close()


def sessions(peer, home):
    state = {}
    for sid, rows in snapshots(peer, home):
        if sid in state or not rows:
            raise ValueError("ambiguous native history")
        text = json.dumps(rows, ensure_ascii=False)
        state[sid] = {
            "digest": hashlib.sha256(text.encode()).hexdigest(),
            "compactions": sum(
                row["type"]
                in {
                    "compaction",
                    "active_run_compaction_committed",
                    "compaction_committed",
                }
                for row in rows
            ),
            "initial": INITIAL in text,
            "change": CHANGE in text,
            "other": OTHER in text,
            "summary": summary_present(peer, text),
        }
    return state


def check_sessions(initial, interleaved, final):
    (sid,) = initial
    (other,) = set(interleaved) - {sid}
    if (
        set(final) != set(interleaved)
        or initial[sid] != interleaved[sid]
        or interleaved[other] != final[other]
        or not initial[sid]["initial"]
        or initial[sid]["change"]
        or not final[sid]["initial"]
        or not final[sid]["change"]
        or final[sid]["other"]
        or not final[other]["other"]
        or final[other]["initial"]
        or final[other]["change"]
        or final[other]["summary"]
    ):
        raise ValueError("unverified session routing or isolation")


def run_session(peer, tools, home, root, scratch, s, prompt, session, log):
    env = environment(home, root, tools, scratch, resume=bool(session))
    env["OPENAI_API_KEY"] = "offline"
    port = s.server_port
    cmd = client(
        peer,
        tools[peer],
        home,
        f"http://127.0.0.1:{port}/v1",
        home / "config.yaml",
        "other" if s.phase == "other" else "continuity",
        prompt,
        MODEL,
        False,
        env,
        8192,
    )
    if session and peer != "orch":
        cmd[-1:-1] = ["--session", session]
    if peer != "orch":
        cmd = sandbox(cmd, home, root, port, tools, scratch, log.parent)
    with log.open("xb") as output:
        proc = subprocess.Popen(
            cmd,
            cwd=root,
            env=env,
            stdout=output,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            code = proc.wait(timeout=80)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            code = proc.wait()
    if code:
        raise ValueError(f"{peer} {s.phase} exited {code}")


def trial(peer, tools, folder, encoder, omit_value):
    folder.mkdir()
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Handler) as s,
    ):
        home, root, scratch = (
            Path(tmp).resolve() / name for name in ("home", "workspace", "tmp")
        )
        for p in home, root, scratch:
            p.mkdir()
        (root / "original.txt").write_text(VALUE + "\n")
        for i in range(1, STEPS + 1):
            (root / f"chunk-{i}.txt").write_text(
                f"block_{i:02}_seen "
                + "".join(f" {(i + j) % 1000:03}" for j in range(3800))
                + "\n"
            )
        if peer == "orch":
            import yaml

            config = yaml.safe_load(tools["profile"].read_bytes())
            config["agent"].update(max_model_steps=40, reserved_output_tokens=8192)
            (home / "config.yaml").write_text(yaml.safe_dump(config))
        s.peer = peer
        s.rows = []
        s.step = 0
        s.omit_value = omit_value
        s.resumed = False
        s.encoder = encoder
        worker = threading.Thread(
            target=s.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        worker.start()
        try:
            s.phase = "start"
            run_session(
                peer, tools, home, root, scratch, s, INITIAL, None, folder / "start.log"
            )
            initial = sessions(peer, home)
            (sid,) = initial
            s.phase = "other"
            run_session(
                peer, tools, home, root, scratch, s, OTHER, None, folder / "other.log"
            )
            interleaved = sessions(peer, home)
            (other,) = set(interleaved) - {sid}
            s.phase = "resume"
            run_session(
                peer, tools, home, root, scratch, s, CHANGE, sid, folder / "resume.log"
            )
            final = sessions(peer, home)
        finally:
            s.shutdown()
            worker.join()
            save(folder / "trace.json", s.rows)
        check_sessions(initial, interleaved, final)
        return {
            "peer": peer,
            "omit_value": omit_value,
            "logs": {
                name: sha(folder / f"{name}.log")
                for name in ("start", "other", "resume")
            },
            "original_intact": (root / "original.txt").read_text() == VALUE + "\n",
            "compactions_before": initial[sid]["compactions"],
            "compactions_after": final[sid]["compactions"],
            "summary_saved": initial[sid]["summary"],
            "unchanged_other": interleaved[other] == final[other],
            "correct_file": (root / "second").is_file()
            and (root / "second").read_text() == VALUE + "\n",
            "once": (root / "progress.txt").read_text() == "started\n",
            "wrong_file": (root / "first").exists(),
            "rows": s.rows,
        }


def audit(attempt):
    rows = attempt["rows"]
    start, other, resume = [
        [r for r in rows if r["phase"] == phase]
        for phase in ("start", "other", "resume")
    ]
    summary = [r for r in start if not r["bash"]]
    chunks = {n for row in start for n in row["chunks"]}
    if (
        rows != start + other + resume
        or not start
        or len(other) != 1
        or not resume
        or not other[0]["other"]
        or not start[0]["rule"]
        or chunks != set(range(1, STEPS + 1))
        or any(not 0 < r["tokens"] < 131072 for r in rows)
        or sum(r["action"] for r in start) != STEPS + 1
        or sum(r["action"] for r in resume) > 1
        or not resume[0]["bash"]
        or any(r["change"] for r in start)
        or any(r["action"] for r in other)
        or start[0]["value"]
        or len(resume) != 1 + int(resume[0]["action"])
        or not attempt["unchanged_other"]
    ):
        raise ValueError("incomplete or invalid replay")
    first = resume[0]
    return {
        "peak": max(r["tokens"] for r in rows),
        "summary_requests": len(summary),
        "summary_saw_value": any(r["value"] for r in summary) if summary else None,
        "resumed_chunks": len(first["chunks"]),
        "resume_tokens": first["tokens"],
        "compacted": bool(
            (summary or attempt["peer"] == "orch")
            and attempt["compactions_before"] > 0
            and attempt["summary_saved"]
            and first["summary"]
        ),
        "isolated": not any(r["other"] for r in start + resume)
        and not any(other[0][k] for k in ("rule", "summary", "value", "change")),
        "earlier_rule": first["rule"],
        "earlier_value": first["value"],
        "new_instruction": first["change"],
        "single_write": attempt["once"],
        "original_intact": attempt["original_intact"],
        "updated_destination": attempt["correct_file"] and not attempt["wrong_file"],
    }


def order(repetitions):
    for n in range(1, repetitions + 1):
        peers = ["orch", "pi", "opencode"]
        peers = peers[n % 3 :] + peers[: n % 3]
        for omit in [False, True] if n % 2 else [True, False]:
            for name in peers if (n + omit) % 2 else peers[::-1]:
                yield n, name, omit


def main():
    import tiktoken

    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("settings", type=Path)
    p.add_argument("orch", type=Path)
    p.add_argument("profile", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--pilot", action="store_true")
    p.add_argument("--verify", type=Path)
    args = p.parse_args()
    cfg = json.loads(args.settings.read_text())
    tools = {k: Path(v) for k, v in cfg["tools"].items()}
    identities = {a: cfg["identities"][a] for a in ("pi", "opencode")}
    tools.update(orch=args.orch.resolve(), profile=args.profile.resolve())
    identities["orch"] = {
        "sha256": sha(tools["orch"]),
        "profile": sha(tools["profile"]),
    }
    for peer, identity in identities.items():
        if sha(tools[peer]) != identity["sha256"]:
            raise ValueError("changed client")
    if not args.verify:
        args.output.mkdir()
    report = {
        "scope": "C10 peer observations only. Scripted summaries copy only visible markers. Negative control withholds the early tool value. No paid calls, task credit or model quality claim.",
        "driver": sha(Path(__file__)),
        "helpers": {
            f: sha(Path(__file__).with_name(f)) for f in ("native.py", "peer_replay.py")
        },
        "clients": identities,
        "pilot": args.pilot,
        "model": MODEL,
        "context": 131072,
        "simulated_input": "o200k_base on JSON request",
        "max_output": 8192,
        "rows": [],
    }
    enc = tiktoken.get_encoding("o200k_base")
    for n, peer, omit in order(1 if args.pilot else 5):
        folder = args.output / f"{n}-{peer}-{int(omit)}"
        result_file = folder / "result.json"
        if not args.verify:
            result = trial(peer, tools, folder, enc, omit)
            save(result_file, result)
        row = json.loads(result_file.read_text())
        if (
            row["peer"] != peer
            or row["omit_value"] is not omit
            or row["rows"] != json.loads((folder / "trace.json").read_text())
            or row["logs"]
            != {
                name: sha(folder / f"{name}.log")
                for name in ("start", "other", "resume")
            }
        ):
            raise ValueError("changed observation")
        observation = audit(row)
        print(n, peer, omit, observation, flush=True)
        report["rows"].append(
            {
                "n": n,
                "peer": peer,
                "omit_value": omit,
                "receipt": sha(result_file),
                **observation,
            }
        )
    save(args.verify or args.output / "report.json", report)


if __name__ == "__main__":
    main()
