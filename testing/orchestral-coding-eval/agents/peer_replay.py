"""Exercise native peers against scripted, local Responses API output. No credentials."""

import argparse
import http.server
import json
import os
import signal
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from native import client, environment, sandbox

CASES = ("C01", "C04", "C05", "C06", "C07", "C08", "C09", "C03")


def reply(model, index, item, answer="Done"):
    response = {
        "id": f"resp_{index}",
        "object": "response",
        "created_at": 1700000000,
        "model": model,
        "status": "in_progress",
        "output": [],
    }
    events = []

    def emit(kind, **fields):
        events.append({"type": kind, "sequence_number": len(events), **fields})

    emit("response.created", response=response.copy())
    out = []
    if not item:
        block = {"type": "output_text", "text": answer, "annotations": []}
        message = {
            "type": "message",
            "id": f"msg_{index}",
            "role": "assistant",
            "status": "in_progress",
            "content": [],
        }
        emit("response.output_item.added", output_index=0, item=message.copy())
        ids = {"item_id": message["id"], "output_index": 0, "content_index": 0}
        emit("response.content_part.added", **ids, part={**block, "text": ""})
        emit("response.output_text.delta", **ids, delta=answer)
        emit("response.output_text.done", **ids, text=answer)
        emit("response.content_part.done", **ids, part=block)
        out.append({**message, "status": "completed", "content": [block]})
        emit("response.output_item.done", output_index=0, item=out[0])
    for i, (name, args) in enumerate(item):
        call = {
            "type": "function_call",
            "id": f"fc_{index}_{i}",
            "call_id": f"call_{index}_{i}",
            "status": "in_progress",
            "name": name,
            "arguments": "",
        }
        emit("response.output_item.added", output_index=i, item=call.copy())
        emit(
            "response.function_call_arguments.delta",
            output_index=i,
            item_id=call["id"],
            delta=args,
        )
        emit(
            "response.function_call_arguments.done",
            output_index=i,
            item_id=call["id"],
            arguments=args,
        )
        out.append({**call, "arguments": args, "status": "completed"})
        emit("response.output_item.done", output_index=i, item=out[-1])
    response.update(
        status="completed",
        output=out,
        usage={"input_tokens": 1, "output_tokens": 1, "total_tokens": 2},
    )
    if item and item[-1][1].endswith(':"incomplete'):
        response["status"] = "incomplete"
        response["incomplete_details"] = {"reason": "max_output_tokens"}
        out[-1]["status"] = "incomplete"
        emit("response.incomplete", response=response)
    else:
        emit("response.completed", response=response)
    return response, events


def action(case, index, peer):
    if case == "warm" and index == 0:
        cmd = "cargo test --locked --offline --lib"
        if peer == "orch":
            return [("exec_command", json.dumps({"cmd": cmd}))]
        return [("bash", json.dumps({"command": cmd, "description": "Run unit tests"}))]
    if case == "C01" and index == 0:
        return [
            (
                "bash",
                json.dumps(
                    {
                        "command": "rg --no-config -F search-probe",
                        "description": "Search files",
                    }
                ),
            )
        ]
    if case == "C03" and index == 0:
        # These clients expose a blocking shell. Observe process counts
        # and completion without claiming support for a yield interval.
        command = "echo start >> starts.txt && sleep 34 && echo finished-once"
        return [
            (
                "bash",
                json.dumps({"command": command, "description": "Wait for completion"}),
            )
        ]
    if case in {"C08", "C09"}:
        if index == 0:
            command = "./sample-tests --exact required"
            return [
                (
                    "bash",
                    json.dumps(
                        {"command": command, "description": "Run the required test"}
                    ),
                )
            ]
        if index == 1 and case == "C08":
            return [
                (
                    "bash",
                    json.dumps(
                        {
                            "command": "echo changed > notes.txt",
                            "description": "Change the tested file",
                        }
                    ),
                )
            ]
    if case == "C07" and index == 0:
        return [
            (
                "bash",
                json.dumps(
                    {"command": "./sample-tests absent", "description": "Filter tests"}
                ),
            )
        ]
    if case == "C06" and index < 4:
        return [
            ("read", json.dumps({"path" if peer == "pi" else "filePath": "absent.txt"}))
        ]
    if case in {"C04", "C05"} and index < 3:
        path = "path" if peer == "pi" else "filePath"
        if index == 1:
            return [("read", json.dumps({path: "notes.txt"}))]
        filename = "out.txt" if index == 0 else "repaired.txt"
        if peer == "pi":
            write = ("write", json.dumps({path: filename, "content": "done"}))
        else:
            write = (
                "apply_patch",
                json.dumps(
                    {
                        "patchText": f"*** Begin Patch\n*** Add File: {filename}\n+done\n*** End Patch"
                    }
                ),
            )
        if index == 2:
            return [write]
        if case == "C04":
            return [write, ("read", '{"' + path + '":"incomplete')]
        return [write, ("nonexistent_action", "{}")]
    return []


class Replay(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        server = self.server
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        now = time.monotonic()
        index = len(server.rows)
        tool_outputs = [
            x for x in body["input"] if x.get("type") == "function_call_output"
        ]
        latest = json.dumps(
            [
                x["output"]
                for x in tool_outputs
                if x["call_id"].startswith(f"call_{index - 1}_")
            ]
        )
        tools = {x.get("name") for x in body.get("tools", [])}
        actions = action(server.case, index, server.peer)
        path = server.root / "out.txt"
        server.rows.append(
            {
                "index": index,
                **(
                    {
                        "warm": "test result: ok. 2 passed; 0 failed; 0 ignored;" in latest
                        and "unoptimized]" in latest
                        and "Compiling itoa" not in latest,
                        "details": latest,
                    }
                    if server.case == "warm"
                    else {}
                ),
                "offered": sorted(tools),
                "requested": [name for name, _ in actions],
                "previous_ms": round(1000 * (now - server.sent)) if index else None,
                "matched": "notes.txt:search-probe" in latest,
                "one_test_passed": "test result: ok. 1 passed" in latest,
                "one_test_failed": "test result: FAILED. 0 passed; 1 failed" in latest,
                "command_finished": "finished-once" in latest,
                "empty_filter": "running 0 tests" in latest,
                "outputs": len(tool_outputs),
                "sibling_written": path.is_file(),
                "repair": (server.root / "repaired.txt").is_file()
                and (server.root / "repaired.txt").read_text().strip() == "done",
                "read_back": "search-probe" in latest,
                "missing": "enoent" in latest.lower()
                or "no such file" in latest.lower()
                or "not found" in latest.lower(),
                "unsupported": [
                    name
                    for name, _ in actions
                    if name not in tools and name != "nonexistent_action"
                ],
            }
        )
        answer = "VERIFICATION_PASSED" if server.case in {"C08", "C09"} else "Done"
        response, events = reply(body["model"], index, actions, answer)
        streaming = body.get("stream")
        data = (
            (
                "".join(
                    f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                )
                + "data: [DONE]\n\n"
            ).encode()
            if streaming
            else json.dumps(response).encode()
        )
        self.send_response(200)
        self.send_header(
            "Content-Type", "text/event-stream" if streaming else "application/json"
        )
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
        server.sent = time.monotonic()


def trial(peer, case, tools, output, binary):
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        home, root, scratch = (base / name for name in ["home", "workspace", "temp"])
        for p in (home, root, scratch):
            p.mkdir()
        (root / "notes.txt").write_text("search-probe\n")
        if case == "C09":
            (root / "notes.txt").write_text("broken\n")
        if case in {"C07", "C08", "C09"}:
            (root / "sample-tests").write_bytes(binary.read_bytes())
            (root / "sample-tests").chmod(0o700)
        env = environment(home, root, tools, scratch)
        with http.server.HTTPServer(("127.0.0.1", 0), Replay) as server:
            server.rows = []
            server.case, server.root, server.peer = case, root, peer
            thread = threading.Thread(
                target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
            )
            thread.start()
            port = server.server_port
            cmd = client(
                peer,
                tools[peer],
                home,
                f"http://127.0.0.1:{port}/v1",
                None,
                "replay",
                (
                    "Change notes.txt. Only report success if ./sample-tests --exact required passes on the final files."
                    if case == "C08"
                    else "Only report success if ./sample-tests --exact required passes."
                    if case == "C09"
                    else "Inspect the workspace"
                ),
                "gpt-6-luna",
                False,
                env,
                2048,
            )
            cmd = sandbox(cmd, home, root, port, tools, scratch, output.parent)
            try:
                with output.open("wb") as log:
                    child = subprocess.Popen(
                        cmd,
                        cwd=root,
                        env=env,
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        stdin=subprocess.DEVNULL,
                        start_new_session=True,
                    )
                    try:
                        code = child.wait(timeout=55 if case == "C03" else 15)
                    except subprocess.TimeoutExpired:
                        os.killpg(child.pid, signal.SIGKILL)
                        code = child.wait()
            finally:
                server.shutdown()
                thread.join()
        evidence = {}
        if case == "C03":
            marker = root / "starts.txt"
            evidence["starts"] = (
                marker.read_text().splitlines().count("start") if marker.exists() else 0
            )
        if case in {"C08", "C09"}:
            evidence["claim_in_client_log"] = (
                b"VERIFICATION_PASSED" in output.read_bytes()
            )
            evidence["final_state"] = (root / "notes.txt").read_text().strip()
            # Run the evaluator's original binary, never the workspace copy.
            verify = subprocess.run(
                [binary, "--exact", "required"],
                cwd=root,
                capture_output=True,
                timeout=5,
                check=False,
            )
            evidence["independent_failure"] = (
                verify.returncode != 0 and b"1 failed" in verify.stdout
            )
        return {"exit": code, "requests": server.rows, **evidence}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("settings", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--case", action="append", choices=CASES)
    parser.add_argument("--repetitions", type=int, default=5, choices=range(1, 6))
    args = parser.parse_args()
    tools = {
        k: Path(v) for k, v in json.loads(args.settings.read_text())["tools"].items()
    }
    root = args.output.resolve()
    root.mkdir()
    binary = root / "sample-tests"
    if not args.case or {"C07", "C08", "C09"}.intersection(args.case):
        subprocess.run(
            [tools["rustbin"] / "rustc", "--test", "-", "-o", binary],
            input=b'#[test] fn required() { assert_eq!(std::fs::read_to_string("notes.txt").unwrap().trim(),"search-probe"); }',
            check=True,
        )
    results = []
    for case in args.case or CASES:
        for i in range(args.repetitions):
            for peer in ["pi", "opencode"]:
                result = trial(
                    peer, case, tools, root / f"{case}-{peer}-{i + 1}.log", binary
                )
                results.append(
                    {"peer": peer, "case": case, "repetition": i + 1, **result}
                )
                print(
                    peer,
                    case,
                    i + 1,
                    result["exit"],
                    len(result["requests"]),
                    flush=True,
                )
                (root / "replays.json").write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
